package protocol

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const Version = "hb.v1"
const MaxPayload = 256 << 10

var (
	ErrQueueFull   = errors.New("queue_full")
	ErrInvalid     = errors.New("invalid_request")
	ErrForbidden   = errors.New("forbidden")
	ErrNotFound    = errors.New("not_found")
	ErrConflict    = errors.New("conflict")
	ErrUnavailable = errors.New("unavailable")
	ErrUnsupported = errors.New("unsupported")
	ErrStale       = errors.New("stale_connection")
)

func ID() string { return rand.Text() }
func Key(parts ...string) string {
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
func Fingerprint(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type Origin struct {
	Frontend string `json:"frontend"`
	Platform string `json:"platform"`
	App      string `json:"app"`
	Tenant   string `json:"tenant"`
	Kind     string `json:"kind"`
	Chat     string `json:"chat"`
	Thread   string `json:"thread,omitempty"`
	Actor    string `json:"actor"`
}

func (o Origin) Validate() error {
	return required(o.Frontend, o.Platform, o.App, o.Tenant, o.Kind, o.Chat, o.Actor)
}

type Target struct {
	Node       string `json:"node"`
	Provider   string `json:"provider"`
	Capability string `json:"capability"`
}
type Resource struct {
	ID    string `json:"id"`
	Units int64  `json:"units"`
}
type Request struct {
	Context       *ContextRef     `json:"context,omitempty"`
	WorkspacePath string          `json:"workspace_path,omitempty"`
	Version       string          `json:"version"`
	RequestID     string          `json:"request_id"`
	Origin        Origin          `json:"origin"`
	Target        Target          `json:"target"`
	Workspace     string          `json:"workspace"`
	Session       string          `json:"session,omitempty"`
	Parent        string          `json:"parent,omitempty"`
	Input         json.RawMessage `json:"input"`
	Resources     []Resource      `json:"resources,omitempty"`
}

func (r Request) Validate() error {
	if r.Context != nil && (!ValidContextID(r.Context.ID) || !ValidContextDigest(r.Context.Digest)) {
		return ErrInvalid
	}
	if r.Version != Version || r.Origin.Validate() != nil || !json.Valid(r.Input) || len(r.Input) > MaxPayload {
		return ErrInvalid
	}
	if err := required(r.RequestID, r.Target.Node, r.Target.Provider, r.Target.Capability, r.Workspace); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, c := range r.Resources {
		if c.ID == "" || c.Units <= 0 || seen[c.ID] || strings.HasPrefix(c.ID, "hb:") {
			return ErrInvalid
		}
		seen[c.ID] = true
	}
	return nil
}

type State string

const (
	Queued      State = "queued"
	Dispatching State = "dispatching"
	Accepted    State = "accepted"
	Running     State = "running"
	Succeeded   State = "succeeded"
	Failed      State = "failed"
	Cancelled   State = "cancelled"
	Unknown     State = "unknown"
)

func (s State) Terminal() bool { return s == Succeeded || s == Failed || s == Cancelled }

type Result struct {
	Preview       *TextPreview    `json:"preview,omitempty"`
	Effort        string          `json:"effort,omitempty"`
	OutputSource  string          `json:"output_source,omitempty"`
	Phase         string          `json:"phase,omitempty"`
	Progress      string          `json:"progress,omitempty"`
	Output        json.RawMessage `json:"output,omitempty"`
	NativeSession string          `json:"native_session,omitempty"`
	NativeRun     string          `json:"native_run,omitempty"`
	Model         string          `json:"model,omitempty"`
	Usage         json.RawMessage `json:"usage,omitempty"`
	ErrorCode     string          `json:"error_code,omitempty"`
}

type Outcome struct {
	State  State
	Result Result
}

func (r Result) Validate() error {
	if r.Preview != nil && (r.OutputSource != "model" || r.Phase != "running" || !ValidPreview(r.Preview.Text)) {
		return ErrInvalid
	}
	if r.OutputSource != "" && r.OutputSource != "model" && r.OutputSource != "system" {
		return ErrInvalid
	}
	for _, raw := range []json.RawMessage{r.Output, r.Usage} {
		if len(raw) > 0 && !json.Valid(raw) {
			return ErrInvalid
		}
	}
	b, err := json.Marshal(r)
	if err != nil || len(b) > MaxPayload {
		return ErrInvalid
	}
	return nil
}

type Task struct {
	ID         string     `json:"id"`
	Attempt    string     `json:"attempt"`
	Owner      string     `json:"owner"`
	Submitter  string     `json:"submitter"`
	Order      int64      `json:"order"`
	Request    Request    `json:"request"`
	Claims     []Resource `json:"claims"`
	SessionKey string     `json:"session_key,omitempty"`
	Depth      int        `json:"depth"`
	State      State      `json:"state"`
	Sequence   int64      `json:"sequence"`
	Result     *Result    `json:"result,omitempty"`
	Created    time.Time  `json:"created"`
}

type Capability struct {
	RequiresWorkspacePath bool            `json:"requires_workspace_path,omitempty"`
	ID                    string          `json:"id"`
	Kind                  string          `json:"kind"`
	Controls              []string        `json:"controls,omitempty"`
	InputSchema           json.RawMessage `json:"input_schema"`
	Resources             []Resource      `json:"resources,omitempty"`
}

func Budget(n Node, c Capability, requested []Resource) ([]Resource, error) {
	capacity := map[string]int64{}
	for _, pool := range n.Pools {
		capacity[pool.ID] = pool.Capacity
	}
	units := map[string]int64{}
	all := append(append([]Resource(nil), c.Resources...), requested...)
	for _, r := range all {
		if r.ID == "" || strings.HasPrefix(r.ID, "hb:") || r.Units < 1 || r.Units > capacity[r.ID] {
			return nil, ErrForbidden
		}
		if r.Units > units[r.ID] {
			units[r.ID] = r.Units
		}
	}
	keys := make([]string, 0, len(units))
	for key := range units {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	result := []Resource{}
	for _, key := range keys {
		result = append(result, Resource{ID: key, Units: units[key]})
	}
	return result, nil
}

type Provider struct {
	Management   string       `json:"management,omitempty"`
	ID           string       `json:"id"`
	Capabilities []Capability `json:"capabilities"`
}
type Workspace struct {
	Recursive bool   `json:"recursive,omitempty"`
	Path      string `json:"path,omitempty"`
	ID        string `json:"id"`
	Resource  string `json:"resource"`
}
type Pool struct {
	ID       string `json:"id"`
	Capacity int64  `json:"capacity"`
}
type Node struct {
	Management  string      `json:"management,omitempty"`
	ID          string      `json:"id"`
	Incarnation string      `json:"incarnation"`
	Epoch       int64       `json:"epoch"`
	Slots       int64       `json:"slots"`
	Providers   []Provider  `json:"providers"`
	Workspaces  []Workspace `json:"workspaces"`
	Pools       []Pool      `json:"pools,omitempty"`
	Seen        time.Time   `json:"seen"`
}

func (n Node) Capability(t Target) (Capability, bool) {
	for _, provider := range n.Providers {
		if provider.ID != t.Provider {
			continue
		}
		for _, c := range provider.Capabilities {
			if c.ID == t.Capability {
				return c, true
			}
		}
	}
	return Capability{}, false
}
func (n Node) Validate() error {
	if required(n.ID, n.Incarnation) != nil || n.Slots < 1 || len(n.Providers) == 0 || len(n.Workspaces) == 0 {
		return ErrInvalid
	}
	seen := map[string]bool{}
	for _, p := range n.Providers {
		if p.ID == "" || seen[p.ID] || len(p.Capabilities) == 0 {
			return ErrInvalid
		}
		seen[p.ID] = true
		caps := map[string]bool{}
		for _, c := range p.Capabilities {
			if required(c.ID, c.Kind) != nil || caps[c.ID] || !json.Valid(c.InputSchema) {
				return ErrInvalid
			}
			caps[c.ID] = true
			if _, err := Budget(n, c, nil); err != nil {
				return err
			}
			if len(c.Controls) != len(unique(c.Controls)) {
				return ErrInvalid
			}
			for _, kind := range c.Controls {
				if required(kind) != nil {
					return ErrInvalid
				}
			}
		}
	}
	seen = map[string]bool{}
	for _, w := range n.Workspaces {
		if required(w.ID, w.Resource) != nil || seen[w.ID] {
			return ErrInvalid
		}
		seen[w.ID] = true
	}
	seen = map[string]bool{}
	for _, p := range n.Pools {
		if p.ID == "" || p.Capacity < 1 || seen[p.ID] || strings.HasPrefix(p.ID, "hb:") {
			return ErrInvalid
		}
		seen[p.ID] = true
	}
	return nil
}
func unique(v []string) []string { c := slices.Clone(v); slices.Sort(c); return slices.Compact(c) }

type Event struct {
	TaskID   string  `json:"task_id"`
	Attempt  string  `json:"attempt"`
	Sequence int64   `json:"sequence"`
	State    State   `json:"state"`
	Result   *Result `json:"result,omitempty"`
}
type Control struct {
	ID      string          `json:"id"`
	Kind    string          `json:"kind"`
	Payload json.RawMessage `json:"payload,omitempty"`
}
type ControlReceipt struct {
	Control   Control `json:"control"`
	TaskID    string  `json:"task_id"`
	Attempt   string  `json:"attempt"`
	Status    string  `json:"status"`
	ErrorCode string  `json:"error_code,omitempty"`
}
type Delivery struct {
	ID     string  `json:"id"`
	Order  int64   `json:"order"`
	TaskID string  `json:"task_id"`
	Origin Origin  `json:"origin"`
	State  State   `json:"state"`
	Result *Result `json:"result,omitempty"`
}
type Principal struct {
	ID   string
	Role string
}

func required(values ...string) error {
	for _, v := range values {
		if strings.TrimSpace(v) == "" || len(v) > 256 || strings.ContainsRune(v, 0) {
			return fmt.Errorf("%w: missing or oversized identifier", ErrInvalid)
		}
	}
	return nil
}
