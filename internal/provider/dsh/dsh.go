// Package dsh adapts the pinned official JavaScript Harness to the Go Provider port.
// An isolated subprocess owns each native session for the duration of a turn;
// the coordinator owns scheduling, while native JSONL owns model execution proof.
package dsh

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/balance"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

const Version = "hb.dsh.stdio.v1"
const Capability = "agent.dsh.turn.v1"

type Model struct {
	Provider        string `json:"provider"`
	Model           string `json:"model"`
	ReasoningEffort string `json:"reasoningEffort,omitempty"`
}
type Config struct {
	ID             string                `json:"id"`
	NodeBinary     string                `json:"node_binary"`
	Worker         string                `json:"worker"`
	StateDir       string                `json:"state_dir"`
	KeyFile        string                `json:"key_file"`
	Model          Model                 `json:"model"`
	MaxTokens      int                   `json:"max_tokens"`
	TimeoutSeconds int                   `json:"timeout_seconds"`
	Resources      []p.Resource          `json:"resources,omitempty"`
	Tools          []registry.ToolConfig `json:"tools,omitempty"`
	Plugins        *PluginConfig         `json:"plugins,omitempty"`
}
type Input struct {
	Text string `json:"text"`
}
type activity struct {
	mu      sync.Mutex
	input   io.WriteCloser
	replies map[string]chan bool
	done    chan struct{}
	ready   chan struct{}
	scope   string
}

func (a *activity) send(v any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if pipe, ok := a.input.(*os.File); ok {
		_ = pipe.SetWriteDeadline(time.Now().Add(3 * time.Second))
		defer pipe.SetWriteDeadline(time.Time{})
	}
	return json.NewEncoder(a.input).Encode(v)
}

type Provider struct {
	balance      port.BalanceReader
	config       Config
	mu           sync.Mutex
	active       map[string]*activity
	tools        []port.ToolSource
	journal      recoveryJournal
	lock         *os.File
	pluginActive int
}

func New(raw []byte) (port.Provider, error) {
	return NewWithTools(raw, nil)
}
func NewWithTools(raw []byte, factories registry.ToolFactories) (port.Provider, error) {
	var c Config
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&c) != nil {
		return nil, p.ErrInvalid
	}
	if c.NodeBinary == "" {
		c.NodeBinary = "node"
	}
	if c.Model.Provider == "" {
		c.Model.Provider = "deepseek-official"
	}
	if c.Model.Model == "" {
		c.Model.Model = "deepseek-flash"
	}
	if c.MaxTokens == 0 {
		c.MaxTokens = 16384
	}
	if c.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 900
	}
	if c.ID == "" || !filepath.IsAbs(c.Worker) || !filepath.IsAbs(c.StateDir) || c.Model.Provider != "deepseek-official" || c.MaxTokens < 1 || c.MaxTokens > 393216 || c.TimeoutSeconds < 1 {
		return nil, p.ErrInvalid
	}
	if c.Plugins != nil {
		if len(c.Plugins.AllowedOrigins) == 0 {
			return nil, p.ErrInvalid
		}
		for _, o := range c.Plugins.AllowedOrigins {
			if o.Validate() != nil {
				return nil, p.ErrInvalid
			}
		}
	}
	if _, err := exec.LookPath(c.NodeBinary); err != nil {
		return nil, p.ErrInvalid
	}
	worker, err := os.Stat(c.Worker)
	if err != nil || !worker.Mode().IsRegular() {
		return nil, p.ErrInvalid
	}
	if _, err := privatefile.Read(c.KeyFile); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(c.StateDir, 0700); err != nil {
		return nil, p.ErrInvalid
	}
	info, err := os.Lstat(c.StateDir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrInvalid
	}
	tools, err := factories.Build(c.Tools)
	if err != nil {
		return nil, err
	}
	d := &Provider{config: c, active: map[string]*activity{}, tools: tools, balance: &balance.DeepSeek{KeyFile: c.KeyFile}}
	if err := d.openRecovery(); err != nil {
		return nil, err
	}
	return d, nil
}
func (d *Provider) Descriptor() p.Provider {
	return p.Provider{ID: d.config.ID, Management: p.AgentVersion, Capabilities: []p.Capability{{ID: Capability, Kind: "agent", Controls: []string{"cancel", "steer"}, InputSchema: json.RawMessage(`{"type":"object","required":["text"],"properties":{"text":{"type":"string"}},"additionalProperties":false}`), Resources: d.config.Resources}}}
}
func (d *Provider) Execute(ctx context.Context, in port.Invocation) (outcome p.Outcome, resultErr error) {
	var input Input
	decoder := json.NewDecoder(bytes.NewReader(in.Task.Request.Input))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || strings.TrimSpace(input.Text) == "" {
		return p.Outcome{State: p.Failed, Result: p.Result{ErrorCode: "invalid_dsh_input"}}, nil
	}
	session, fresh, err := d.reserve(in)
	if err != nil {
		return p.Outcome{}, err
	}
	if !fresh {
		return d.Reconcile(ctx, in)
	}
	defer func() {
		if outcome.State.Terminal() && resultErr == nil {
			d.mu.Lock()
			r := d.journal.Receipts[in.Task.ID]
			r.Outcome = &outcome
			if d.saveRecovery() != nil {
				outcome = p.Outcome{}
				resultErr = p.ErrUnavailable
			}
			d.mu.Unlock()
		}
	}()
	nativeTask := in.Task.Attempt
	tools := map[string]port.Tool{}
	definitions := []port.ToolDefinition{}
	bound := registry.BoundTools(d.tools, in)
	if d.pluginsAllowed(in.Task.Request.Origin) {
		bound = append(bound, &pluginTool{provider: d, invocation: in})
	}
	for _, tool := range bound {
		definition := tool.Definition()
		if definition.Name == "" || tools[definition.Name] != nil {
			return p.Outcome{}, p.ErrConflict
		}
		tools[definition.Name] = tool
		definitions = append(definitions, definition)
	}
	toolCtx, cancelTools := context.WithCancel(ctx)
	var toolWorkers sync.WaitGroup
	// Tool lifetime belongs to the native invocation. Cancellation never holds
	// the control reader behind a CLI subprocess, and no child outlives Execute.
	defer func() { cancelTools(); toolWorkers.Wait() }()
	cmd := exec.Command(d.config.NodeBinary, d.config.Worker)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "LANG=C.UTF-8"}
	if d.pluginsAllowed(in.Task.Request.Origin) {
		root := d.pluginRoot(in.Task.Request, in.Workspace)
		cmd.Dir = in.Workspace
		cmd.Env = append(cmd.Env, "DSH_HOME="+filepath.Join(root, "home"), "DSH_AGENTS_HOME="+filepath.Join(root, "agents"))
	}
	// Native libraries can emit diagnostics with private data. Never inherit stdout/stderr.
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	a := &activity{input: stdin, replies: map[string]chan bool{}, done: make(chan struct{}), ready: make(chan struct{}), scope: d.scope(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace, in.Task.ID)}
	d.mu.Lock()
	if _, ok := d.active[in.Task.ID]; ok {
		d.mu.Unlock()
		return p.Outcome{}, p.ErrConflict
	}
	d.active[in.Task.ID] = a
	d.mu.Unlock()
	defer func() { close(a.done); stdin.Close(); d.mu.Lock(); delete(d.active, in.Task.ID); d.mu.Unlock() }()
	if err = cmd.Start(); err != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	hardStop := time.AfterFunc(time.Duration(d.config.TimeoutSeconds)*time.Second, func() { _ = cmd.Process.Kill() })
	defer hardStop.Stop()
	go func() {
		select {
		case <-ctx.Done():
		case <-a.done:
			return
		}
		deadline := time.NewTimer(4 * time.Second)
		defer deadline.Stop()
		select {
		case <-deadline.C:
			_ = cmd.Process.Kill()
		case <-a.done:
		}
	}()
	command := map[string]any{"version": Version, "method": "run", "session": session, "task": nativeTask, "workspace": in.Workspace, "sessions_root": filepath.Join(d.config.StateDir, session), "key_file": d.config.KeyFile, "model": d.config.Model, "text": in.Prompt(input.Text), "max_tokens": d.config.MaxTokens, "tools": definitions}
	if d.pluginsAllowed(in.Task.Request.Origin) {
		command["plugin_profile"] = d.pluginRoot(in.Task.Request, in.Workspace)
	}
	if err = a.send(command); err != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	close(a.ready)
	type frame struct {
		Version   string          `json:"version"`
		Type      string          `json:"type"`
		ID        string          `json:"id"`
		OK        bool            `json:"ok"`
		Model     *Model          `json:"model"`
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
		Result    struct {
			ErrorCode   string          `json:"errorCode"`
			TextSource  string          `json:"textSource"`
			State       string          `json:"state"`
			Text        string          `json:"text"`
			Usage       json.RawMessage `json:"usage"`
			ActualModel *Model          `json:"actualModel"`
		} `json:"result"`
	}
	frames := make(chan frame)
	finished := make(chan struct{})
	defer close(finished)
	go func() {
		defer close(frames)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), p.MaxPayload*2)
		for scanner.Scan() {
			var f frame
			if json.Unmarshal(scanner.Bytes(), &f) != nil || f.Version != Version {
				select {
				case frames <- frame{Type: "protocol_error"}:
				case <-finished:
				}
				return
			}
			select {
			case frames <- f:
			case <-finished:
				return
			}
		}
	}()
	timer := time.NewTimer(time.Duration(d.config.TimeoutSeconds) * time.Second)
	defer timer.Stop()
	cancelled := ctx.Done()
	toolCalls := map[string]context.CancelFunc{}
	for {
		select {
		case <-cancelled:
			// Native cancellation needs its own completion proof; cancelling the Go
			// invocation does not turn an interrupted transport into a terminal result.
			_ = a.send(map[string]any{"version": Version, "method": "control", "id": "lifecycle-cancel", "kind": "cancel"})
			cancelled = nil
			timer.Reset(4 * time.Second)
		case <-timer.C:
			return p.Outcome{}, &p.ExecutionError{Code: "provider_timeout"}
		case f, ok := <-frames:
			if !ok {
				return p.Outcome{}, &p.ExecutionError{Code: "provider_stream_closed"}
			}
			if f.Type == "protocol_error" {
				return p.Outcome{}, &p.ExecutionError{Code: "provider_protocol_error"}
			}
			if f.Type == "tool_cancel" {
				if cancel := toolCalls[f.ID]; cancel != nil {
					cancel()
				}
				continue
			}
			if f.Type == "tool_call" {
				if f.ID == "" || len(f.ID) > 256 || toolCalls[f.ID] != nil || len(toolCalls) >= 128 {
					return p.Outcome{}, p.ErrInvalid
				}
				callCtx, cancel := context.WithCancel(toolCtx)
				toolCalls[f.ID] = cancel
				tool := tools[f.Name]
				toolWorkers.Go(func() {
					defer cancel()
					value := json.RawMessage(`null`)
					code := "tool_unavailable"
					if tool != nil {
						func() {
							defer func() {
								if recover() != nil {
									code = "tool_failed"
								}
							}()
							v, e := tool.Call(callCtx, port.ToolCall{ID: f.ID, Arguments: f.Arguments})
							if e == nil && len(v) <= p.MaxPayload && json.Valid(v) {
								value = v
								code = ""
							} else {
								code = "tool_failed"
							}
						}()
					}
					_ = a.send(map[string]any{"version": Version, "method": "tool_result", "id": f.ID, "value": value, "error": code})
				})
				continue
			}
			if f.Type == "control" {
				a.mu.Lock()
				ch := a.replies[f.ID]
				a.mu.Unlock()
				if ch != nil {
					select {
					case ch <- f.OK:
					default:
					}
				}
				continue
			}
			if f.Type == "model" && f.Model != nil {
				if in.Observe != nil {
					if err := in.Observe(p.Result{NativeSession: session, NativeRun: nativeTask, Model: f.Model.Provider + "/" + f.Model.Model}); err != nil {
						return p.Outcome{}, p.ErrUnavailable
					}
				}
				continue
			}
			if f.Type != "result" {
				return p.Outcome{}, p.ErrUnavailable
			}
			states := map[string]p.State{"completed": p.Succeeded, "cancelled": p.Cancelled, "failed": p.Failed, "unknown": p.Unknown}
			state, ok := states[f.Result.State]
			if !ok {
				return p.Outcome{}, &p.ExecutionError{Code: "provider_stream_closed"}
			}
			out, _ := json.Marshal(Input{Text: f.Result.Text})
			result := p.Result{ErrorCode: p.NativeDiagnosticCode(f.Result.ErrorCode), OutputSource: f.Result.TextSource, Output: out, NativeSession: session, NativeRun: nativeTask, Usage: f.Result.Usage}
			if f.Result.ActualModel != nil {
				result.Model = f.Result.ActualModel.Provider + "/" + f.Result.ActualModel.Model
			}
			if result.Validate() != nil {
				return p.Outcome{}, p.ErrUnavailable
			}
			return p.Outcome{State: state, Result: result}, nil
		}
	}
}
func (d *Provider) Control(ctx context.Context, in port.Invocation, c p.Control) error {
	if c.Kind != "cancel" && c.Kind != "steer" {
		return p.ErrUnsupported
	}
	var payload Input
	if c.Kind == "steer" && (json.Unmarshal(c.Payload, &payload) != nil || strings.TrimSpace(payload.Text) == "") {
		return p.ErrInvalid
	}
	d.mu.Lock()
	a := d.active[in.Task.ID]
	r := d.journal.Receipts[in.Task.ID]
	valid := r != nil && r.Attempt == in.Task.Attempt && r.Fingerprint == p.Fingerprint(in.Task.Request)
	d.mu.Unlock()
	if !valid {
		return p.ErrForbidden
	}
	if a == nil {
		return p.ErrUnavailable
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	select {
	case <-a.ready:
	case <-a.done:
		return p.ErrUnavailable
	case <-wait.Done():
		return p.ErrUnavailable
	}
	reply := make(chan bool, 1)
	a.mu.Lock()
	if _, ok := a.replies[c.ID]; ok {
		a.mu.Unlock()
		return p.ErrConflict
	}
	a.replies[c.ID] = reply
	a.mu.Unlock()
	defer func() { a.mu.Lock(); delete(a.replies, c.ID); a.mu.Unlock() }()
	if a.send(map[string]any{"version": Version, "method": "control", "id": c.ID, "kind": c.Kind, "text": payload.Text}) != nil {
		return p.ErrUnavailable
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case ok := <-reply:
		if ok {
			return nil
		}
		return p.ErrConflict
	case <-a.done:
		return p.ErrUnavailable
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return p.ErrUnavailable
	}
}

var _ port.Provider = (*Provider)(nil)
