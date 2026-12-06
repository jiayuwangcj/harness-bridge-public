package coordinator

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"strings"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Grant struct {
	Workspaces  []string `json:"workspaces,omitempty"`
	AllowTopics bool     `json:"allow_topics,omitempty"`
	Subject     string   `json:"subject"`
	Origin      p.Origin `json:"origin"`
	Target      p.Target `json:"target"`
	Workspace   string   `json:"workspace"`
	Session     string   `json:"session,omitempty"`
}
type ACL []Grant

func (a ACL) Authorize(_ context.Context, who p.Principal, r p.Request) error {
	for _, g := range a {
		if g.Subject != who.ID || g.Target != r.Target {
			continue
		}
		expected := g.Session
		if g.Origin != r.Origin {
			root := r.Origin
			root.Thread = ""
			if !g.AllowTopics || g.Origin.Kind != "group" || g.Origin.Thread != "" || r.Origin.Thread == "" || root != g.Origin {
				continue
			}
			expected = p.Key(expected, r.Origin.Thread)
		}
		if g.Workspace == r.Workspace && expected == r.Session {
			return nil
		}
		for _, id := range append([]string{g.Workspace}, g.Workspaces...) {
			if p.WorkspaceAuthorized(id, r.Workspace, r.WorkspacePath) && p.WorkspaceSession(expected, r.Workspace) == r.Session {
				return nil
			}
		}
	}
	return p.ErrForbidden
}

type Credential struct {
	Token string `json:"token"`
	ID    string `json:"id"`
	Role  string `json:"role"`
}
type Tokens []Credential

func (t Tokens) Authenticate(_ context.Context, token string) (p.Principal, error) {
	got := sha256.Sum256([]byte(token))
	for _, entry := range t {
		expected := sha256.Sum256([]byte(entry.Token))
		if token != "" && subtle.ConstantTimeCompare(got[:], expected[:]) == 1 {
			return p.Principal{ID: entry.ID, Role: entry.Role}, nil
		}
	}
	return p.Principal{}, p.ErrForbidden
}
func (t Tokens) Validate() error {
	seen := map[string]bool{}
	identities := map[string]bool{}
	for _, c := range t {
		if len(c.Token) < 32 || strings.TrimSpace(c.ID) == "" || c.Role != "frontend" && c.Role != "node" || seen[c.Token] || identities[c.ID] {
			return p.ErrInvalid
		}
		seen[c.Token] = true
		identities[c.ID] = true
	}
	if len(t) == 0 {
		return p.ErrInvalid
	}
	return nil
}

type Service struct {
	ClusterEnabled     bool
	ClusterReadOrigins []p.Origin
	Store              port.Repository
	Policy             port.Policy
}

func (s *Service) Submit(ctx context.Context, who p.Principal, r p.Request) (p.Task, error) {
	if who.ID == "" || who.Role != "frontend" && who.Role != "node" {
		return p.Task{}, p.ErrForbidden
	}
	if err := r.Validate(); err != nil {
		return p.Task{}, err
	}
	if who.Role == "frontend" && (r.Origin.Frontend != who.ID || r.Parent != "") {
		return p.Task{}, p.ErrForbidden
	}
	if err := s.Policy.Authorize(ctx, who, r); err != nil {
		return p.Task{}, err
	}
	return s.Store.Submit(ctx, who, r)
}
func (s *Service) Get(ctx context.Context, who p.Principal, id string) (p.Task, error) {
	t, err := s.Store.Get(ctx, id)
	if err != nil {
		return t, err
	}
	if who.ID != t.Owner && who.ID != t.Submitter {
		return p.Task{}, p.ErrForbidden
	}
	return t, nil
}
func (s *Service) Control(ctx context.Context, who p.Principal, id string, c p.Control) (p.ControlReceipt, error) {
	if _, err := s.Get(ctx, who, id); err != nil {
		return p.ControlReceipt{}, err
	}
	return s.Store.QueueControl(ctx, id, c)
}

// BoundClient uses exactly the same service contract for in-process direct mode.
type BoundClient struct {
	Service   *Service
	Principal p.Principal
}

func (b BoundClient) Submit(ctx context.Context, r p.Request) (p.Task, error) {
	return b.Service.Submit(ctx, b.Principal, r)
}
func (b BoundClient) Get(ctx context.Context, id string) (p.Task, error) {
	return b.Service.Get(ctx, b.Principal, id)
}
func (b BoundClient) Control(ctx context.Context, id string, c p.Control) (p.ControlReceipt, error) {
	return b.Service.Control(ctx, b.Principal, id, c)
}

var _ port.TaskClient = BoundClient{}
