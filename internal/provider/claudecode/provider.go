// Package claudecode adapts the pinned official Claude Agent SDK to Provider.
// Native execution, hub admission and chat delivery retain separate evidence.
package claudecode

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/balance"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

const Version = "hb.claude-code.stdio.v1"
const Capability = "agent.claude-code.turn.v1"
const NativeVersion = "2.1.237"

type Config struct {
	Runtime           string                `json:"runtime,omitempty"`
	ID                string                `json:"id"`
	NodeBinary        string                `json:"node_binary"`
	Worker            string                `json:"worker"`
	Binary            string                `json:"binary,omitempty"`
	StateDir          string                `json:"state_dir"`
	KeyFile           string                `json:"key_file"`
	BaseURL           string                `json:"base_url,omitempty"`
	Model             p.ModelSelection      `json:"model,omitempty"`
	Models            []string              `json:"models,omitempty"`
	AutoCompactWindow int                   `json:"auto_compact_window,omitempty"`
	TimeoutSeconds    int                   `json:"timeout_seconds,omitempty"`
	Resources         []p.Resource          `json:"resources,omitempty"`
	Tools             []registry.ToolConfig `json:"tools,omitempty"`
}
type session struct {
	ID        string           `json:"id"`
	Scope     string           `json:"scope"`
	Workspace string           `json:"workspace"`
	Started   bool             `json:"started"`
	Model     p.ModelSelection `json:"model"`
}
type receipt struct {
	Task        string     `json:"task"`
	Attempt     string     `json:"attempt"`
	Fingerprint string     `json:"fingerprint"`
	Scope       string     `json:"scope"`
	Session     string     `json:"session"`
	Run         string     `json:"run"`
	Phase       string     `json:"phase"`
	Order       int64      `json:"order"`
	Outcome     *p.Outcome `json:"outcome,omitempty"`
}
type mutation struct {
	Fingerprint string          `json:"fingerprint"`
	Response    p.AgentResponse `json:"response"`
}
type toolReceipt struct {
	Fingerprint string          `json:"fingerprint"`
	Done        bool            `json:"done"`
	Value       json.RawMessage `json:"value"`
	Error       string          `json:"error"`
}
type journal struct {
	Runtime   string                 `json:"runtime"`
	Version   string                 `json:"version"`
	Sessions  map[string]session     `json:"sessions"`
	Receipts  map[string]receipt     `json:"receipts"`
	Mutations map[string]mutation    `json:"mutations"`
	Tools     map[string]toolReceipt `json:"tools"`
}
type activity struct {
	input       io.WriteCloser
	in          port.Invocation
	mu          sync.Mutex
	replies     map[string]chan bool
	ready, done chan struct{}
}

func (a *activity) send(value any) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if f, ok := a.input.(*os.File); ok {
		_ = f.SetWriteDeadline(time.Now().Add(2 * time.Second))
		defer f.SetWriteDeadline(time.Time{})
	}
	return json.NewEncoder(a.input).Encode(value)
}

type Provider struct {
	balance    port.BalanceReader
	taskGates  sync.Map
	operations int
	config     Config
	tools      []port.ToolSource
	mu         sync.Mutex
	journal    journal
	lock       *os.File
	active     map[string]*activity
}

func decode(raw []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(value) != nil || d.Decode(new(any)) != io.EOF {
		return p.ErrInvalid
	}
	return nil
}
func New(raw []byte) (port.Provider, error) { return NewWithTools(raw, nil) }
func NewWithTools(raw []byte, factories registry.ToolFactories) (port.Provider, error) {
	var c Config
	if decode(raw, &c) != nil {
		return nil, p.ErrInvalid
	}
	if c.Runtime == "" {
		c.Runtime = "native"
	}
	if c.Runtime != "native" && c.Runtime != "node" {
		return nil, p.ErrUnsupported
	}
	if c.NodeBinary == "" {
		c.NodeBinary = "node"
	}
	if c.BaseURL == "" {
		c.BaseURL = os.Getenv("ANTHROPIC_BASE_URL")
	}
	if c.Model.Model == "" {
		c.Model.Model = os.Getenv("ANTHROPIC_MODEL")
	}
	if c.Model.Effort == "" {
		c.Model.Effort = os.Getenv("CLAUDE_CODE_EFFORT_LEVEL")
	}
	if c.AutoCompactWindow == 0 {
		if value := os.Getenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW"); value != "" {
			var err error
			c.AutoCompactWindow, err = strconv.Atoi(value)
			if err != nil {
				return nil, p.ErrInvalid
			}
		} else {
			c.AutoCompactWindow = 786432
		}
	}
	// Both pinned runtimes accept plain token counts in this range. Setting an
	// explicit window also enables proactive compaction in non-interactive SDK
	// runs; shell-only settings would otherwise be lost by environment isolation.
	if c.AutoCompactWindow < 100000 || c.AutoCompactWindow > 1000000 {
		return nil, p.ErrInvalid
	}
	if c.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 86400
	}
	u, e := url.Parse(c.BaseURL)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost"))) || c.ID == "" || !filepath.IsAbs(c.Worker) || !filepath.IsAbs(c.StateDir) || !filepath.IsAbs(c.KeyFile) || c.Binary != "" && !filepath.IsAbs(c.Binary) || c.Model.Model == "" || !validEffort(c.Model.Effort) || c.TimeoutSeconds < 1 || c.TimeoutSeconds > 86400 {
		return nil, p.ErrInvalid
	}
	if _, e = exec.LookPath(c.NodeBinary); e != nil {
		return nil, p.ErrInvalid
	}
	if info, e := os.Stat(c.Worker); e != nil || !info.Mode().IsRegular() {
		return nil, p.ErrInvalid
	}
	if _, e = privatefile.Read(c.KeyFile); e != nil {
		return nil, e
	}
	if len(c.Models) == 0 {
		c.Models = []string{c.Model.Model}
	}
	seen := map[string]bool{}
	for _, m := range c.Models {
		if strings.TrimSpace(m) == "" || strings.ContainsAny(m, "\r\n\x00") || seen[m] {
			return nil, p.ErrInvalid
		}
		seen[m] = true
	}
	if !seen[c.Model.Model] {
		return nil, p.ErrInvalid
	}
	probe, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probe, c.NodeBinary, c.Worker, "--version", c.Runtime)
	cmd.Stdin = nil
	cmd.Stderr = io.Discard
	version, e := cmd.Output()
	if e != nil || strings.TrimSpace(string(version)) != Version+" "+runtimeVersion(c.Runtime) {
		return nil, p.ErrUnsupported
	}
	sources, e := factories.Build(c.Tools)
	if e != nil {
		return nil, e
	}
	if os.MkdirAll(c.StateDir, 0700) != nil {
		return nil, p.ErrUnavailable
	}
	info, e := os.Lstat(c.StateDir)
	if e != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrInvalid
	}
	lock, e := os.OpenFile(filepath.Join(c.StateDir, "owner.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if e != nil {
		return nil, p.ErrUnavailable
	}
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		lock.Close()
		return nil, p.ErrConflict
	}
	s := &Provider{config: c, tools: sources, lock: lock, active: map[string]*activity{}, journal: journal{Version: Version, Runtime: c.Runtime, Sessions: map[string]session{}, Receipts: map[string]receipt{}, Mutations: map[string]mutation{}, Tools: map[string]toolReceipt{}}}
	if balance.DeepSeekBase(c.BaseURL) {
		s.balance = &balance.DeepSeek{KeyFile: c.KeyFile}
	}
	path := filepath.Join(c.StateDir, "registry.json")
	if _, e = os.Lstat(path); e == nil {
		b, err := privatefile.ReadLimited(path, 64<<20)
		if err != nil || decode(b, &s.journal) != nil || s.journal.Version != Version || s.journal.Sessions == nil || s.journal.Receipts == nil || s.journal.Mutations == nil || s.journal.Tools == nil {
			_ = s.Close()
			return nil, p.ErrInvalid
		}
	} else if !os.IsNotExist(e) {
		_ = s.Close()
		return nil, p.ErrUnavailable
	}
	if s.journal.Runtime == "" {
		s.journal.Runtime = "native"
	}
	if s.journal.Runtime != c.Runtime {
		_ = s.Close()
		return nil, p.ErrConflict
	}
	return s, nil
}
func runtimeVersion(runtime string) string {
	if runtime == "node" {
		return "2.1.112"
	}
	return NativeVersion
}
func validEffort(v string) bool {
	return v == "" || v == "low" || v == "medium" || v == "high" || v == "max"
}
func (s *Provider) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.active) != 0 || s.operations != 0 {
		return p.ErrConflict
	}
	if s.lock == nil {
		return nil
	}
	e := s.lock.Close()
	s.lock = nil
	return e
}

// Preparing alone is proof of no input only after the original caller has
// stopped. Hold a nonblocking task gate across admission through child cleanup,
// so a fresh management request cannot reconcile the live preparing window.
func (s *Provider) claimTask(id string) (func(), error) {
	v, _ := s.taskGates.LoadOrStore(id, new(sync.Mutex))
	gate := v.(*sync.Mutex)
	if !gate.TryLock() {
		return nil, p.ErrConflict
	}
	s.mu.Lock()
	if s.lock == nil {
		s.mu.Unlock()
		gate.Unlock()
		return nil, p.ErrUnavailable
	}
	s.operations++
	s.mu.Unlock()
	return func() { s.mu.Lock(); s.operations--; s.mu.Unlock(); gate.Unlock() }, nil
}

// Copy-on-write leaves no in-memory permission or terminal result behind when
// persistence fails. The original journal remains the recovery authority.
func (s *Provider) update(fn func(*journal) error) error {
	raw, e := json.Marshal(s.journal)
	if e != nil {
		return p.ErrUnavailable
	}
	var next journal
	if json.Unmarshal(raw, &next) != nil {
		return p.ErrUnavailable
	}
	if e = fn(&next); e != nil {
		return e
	}
	raw, e = json.Marshal(next)
	if e != nil || len(raw) > 64<<20 {
		return p.ErrUnavailable
	}
	if e = privatefile.Write(filepath.Join(s.config.StateDir, "registry.json"), raw); e != nil {
		return p.ErrUnavailable
	}
	s.journal = next
	return nil
}
func uuid() string {
	var b [16]byte
	_, e := rand.Read(b[:])
	if e != nil {
		panic("system_random_unavailable")
	}
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	v := hex.EncodeToString(b[:])
	return v[:8] + "-" + v[8:12] + "-" + v[12:16] + "-" + v[16:20] + "-" + v[20:]
}
func scope(r p.Request, path string) string {
	return p.Key(p.Fingerprint(r.Origin), p.Fingerprint(r.Target), r.Workspace, r.Session, path)
}
func (s *Provider) Descriptor() p.Provider {
	return p.Provider{ID: s.config.ID, Management: p.AgentVersion, Capabilities: []p.Capability{{ID: Capability, Kind: "agent", RequiresWorkspacePath: true, Controls: []string{"cancel"}, Resources: s.config.Resources, InputSchema: json.RawMessage(`{"type":"object","required":["text"],"properties":{"text":{"type":"string"},"operation":{"enum":["compact"]}},"additionalProperties":false}`)}}}
}
func (s *Provider) validate(in port.Invocation) error {
	r := in.Task.Request
	if r.Validate() != nil || in.Task.ID == "" || in.Task.Attempt == "" || r.Target.Provider != s.config.ID || r.Target.Capability != Capability || r.Session == "" || !filepath.IsAbs(in.Workspace) || r.WorkspacePath != in.Workspace {
		return p.ErrForbidden
	}
	return nil
}
func (s *Provider) reserve(in port.Invocation) (receipt, session, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return receipt{}, session{}, false, p.ErrUnavailable
	}
	if r, ok := s.journal.Receipts[in.Task.ID]; ok {
		if r.Attempt != in.Task.Attempt || r.Fingerprint != p.Fingerprint(in.Task.Request) || r.Scope != scope(in.Task.Request, in.Workspace) {
			return receipt{}, session{}, false, p.ErrConflict
		}
		return r, s.journal.Sessions[r.Scope], false, nil
	}
	key := scope(in.Task.Request, in.Workspace)
	for _, r := range s.journal.Receipts {
		if r.Scope == key && r.Outcome == nil {
			return receipt{}, session{}, false, p.ErrConflict
		}
	}
	ss, ok := s.journal.Sessions[key]
	var input struct {
		Operation string `json:"operation"`
	}
	_ = json.Unmarshal(in.Task.Request.Input, &input)
	if input.Operation == "compact" && (!ok || !ss.Started) {
		return receipt{}, session{}, false, p.ErrNotFound
	}
	if !ok {
		ss = session{ID: uuid(), Scope: key, Workspace: in.Workspace}
	}
	r := receipt{Task: in.Task.ID, Attempt: in.Task.Attempt, Fingerprint: p.Fingerprint(in.Task.Request), Scope: key, Session: ss.ID, Run: uuid(), Phase: "preparing", Order: in.Task.Order}
	e := s.update(func(j *journal) error { j.Sessions[key] = ss; j.Receipts[in.Task.ID] = r; return nil })
	return r, ss, true, e
}
func (s *Provider) evidencePath(r receipt) string {
	return filepath.Join(s.config.StateDir, "evidence", p.Key(r.Task, r.Attempt)+".json")
}
func (s *Provider) environment(model p.ModelSelection) ([]string, error) {
	secret, e := privatefile.Read(s.config.KeyFile)
	if e != nil {
		return nil, e
	}
	key := strings.TrimSpace(string(secret))
	if key == "" || strings.ContainsAny(key, "\r\n\x00") {
		return nil, p.ErrInvalid
	}
	vars := map[string]string{"ANTHROPIC_BASE_URL": s.config.BaseURL, "ANTHROPIC_AUTH_TOKEN": key, "ANTHROPIC_MODEL": model.Model, "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "DISABLE_AUTOUPDATER": "1", "DISABLE_TELEMETRY": "1", "DISABLE_ERROR_REPORTING": "1", "CLAUDE_CODE_SKIP_MODEL_VALIDATION": "1", "LANG": "C.UTF-8"}
	vars["CLAUDE_CODE_AUTO_COMPACT_WINDOW"] = strconv.Itoa(s.config.AutoCompactWindow)
	for _, k := range []string{"PATH", "HOME", "SHELL", "TMPDIR", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"} {
		if v, ok := os.LookupEnv(k); ok {
			vars[k] = v
		}
	}
	for _, k := range []string{"ANTHROPIC_DEFAULT_OPUS_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL", "ANTHROPIC_DEFAULT_HAIKU_MODEL", "CLAUDE_CODE_SUBAGENT_MODEL"} {
		vars[k] = model.Model
	}
	if model.Effort != "" {
		vars["CLAUDE_CODE_EFFORT_LEVEL"] = model.Effort
	}
	var env []string
	for k, v := range vars {
		env = append(env, k+"="+v)
	}
	return env, nil
}

type frame struct {
	Code      string          `json:"code"`
	Version   string          `json:"version"`
	Type      string          `json:"type"`
	ID        string          `json:"id"`
	OK        bool            `json:"ok"`
	Model     string          `json:"model"`
	Text      string          `json:"text"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
	Evidence  *evidence       `json:"evidence"`
}

func (s *Provider) Execute(ctx context.Context, in port.Invocation) (p.Outcome, error) {
	if e := s.validate(in); e != nil {
		return p.Outcome{}, e
	}
	leave, err := s.claimTask(in.Task.ID)
	if err != nil {
		return p.Outcome{}, err
	}
	defer leave()
	var input struct {
		Text      string `json:"text"`
		Operation string `json:"operation,omitempty"`
	}
	if decode(in.Task.Request.Input, &input) != nil || strings.TrimSpace(input.Text) == "" || input.Operation != "" && input.Operation != "compact" || input.Operation == "compact" && input.Text != "/compact" {
		return p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "invalid_claude_input"}}, nil
	}
	env, e := s.environment(s.config.Model)
	if e != nil {
		return p.Outcome{}, e
	}
	tools := map[string]port.Tool{}
	defs := []port.ToolDefinition{}
	for _, tool := range registry.BoundTools(s.tools, in) {
		d := tool.Definition()
		if d.Name == "" || tools[d.Name] != nil {
			return p.Outcome{}, p.ErrConflict
		}
		tools[d.Name] = tool
		defs = append(defs, d)
	}
	r, ss, fresh, e := s.reserve(in)
	if e != nil {
		if e == p.ErrNotFound && input.Operation == "compact" {
			return p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "claude_compact_session_missing_no_input", Output: json.RawMessage(`{"text":"当前没有可压缩的原生会话；未调用模型。"}`)}}, nil
		}
		return p.Outcome{}, e
	}
	if !fresh {
		return s.reconcile(in)
	}
	model := ss.Model
	if model.Model == "" {
		model = s.config.Model
	}
	allowed := false
	for _, candidate := range s.config.Models {
		allowed = allowed || candidate == model.Model
	}
	if !allowed {
		return s.commitOutcome(r, p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "claude_model_not_allowed"}})
	}
	env, e = s.environment(model)
	if e != nil {
		return p.Outcome{}, e
	}
	cmd := exec.Command(s.config.NodeBinary, s.config.Worker)
	cmd.Dir = in.Workspace
	cmd.Env = env
	cmd.Stderr = io.Discard
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, e := cmd.StdinPipe()
	if e != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	defer stdin.Close()
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	a := &activity{input: stdin, in: in, replies: map[string]chan bool{}, ready: make(chan struct{}), done: make(chan struct{})}
	s.mu.Lock()
	s.active[in.Task.ID] = a
	s.mu.Unlock()
	toolCtx, cancelTools := context.WithCancel(ctx)
	var workers sync.WaitGroup
	started := false
	defer func() {
		close(a.done)
		cancelTools()
		stdin.Close()
		if started {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
		}
		workers.Wait()
		s.mu.Lock()
		delete(s.active, in.Task.ID)
		s.mu.Unlock()
	}()
	if e = cmd.Start(); e != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	started = true
	s.mu.Lock()
	e = s.update(func(j *journal) error {
		v := j.Receipts[in.Task.ID]
		v.Phase = "submitting"
		j.Receipts[in.Task.ID] = v
		return nil
	})
	s.mu.Unlock()
	if e != nil {
		return p.Outcome{}, e
	}
	run := map[string]any{"activity": in.Activity != nil, "version": Version, "method": "run", "runtime": s.config.Runtime, "task": r.Task, "attempt": r.Attempt, "fingerprint": r.Fingerprint, "session": r.Session, "run": r.Run, "resume": ss.Started, "workspace": in.Workspace, "native_home": filepath.Join(s.config.StateDir, "native"), "evidence": s.evidencePath(r), "model": model.Model, "effort": model.Effort, "tools": defs, "text": in.Prompt(input.Text)}
	if input.Operation == "compact" {
		// A native command must not be wrapped as engineering prose or given
		// host tools. Scheduling and recovery still use the original task receipt.
		run["operation"], run["text"], run["tools"] = "compact", "/compact", []port.ToolDefinition{}
	}
	if s.config.Binary != "" {
		run["binary"] = s.config.Binary
	}
	if e = a.send(run); e != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	close(a.ready)
	frames := make(chan frame)
	readDone := make(chan struct{})
	defer close(readDone)
	go func() {
		defer close(frames)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 4096), p.MaxPayload*2)
		for scanner.Scan() {
			var f frame
			if json.Unmarshal(scanner.Bytes(), &f) != nil || f.Version != Version {
				select {
				case frames <- frame{Type: "protocol_error"}:
				case <-readDone:
				}
				return
			}
			select {
			case frames <- f:
			case <-readDone:
				return
			}
		}
	}()
	timer := time.NewTimer(time.Duration(s.config.TimeoutSeconds) * time.Second)
	defer timer.Stop()
	cancelled := ctx.Done()
	calls := map[string]context.CancelFunc{}
	lastDiagnostic := ""
	for {
		select {
		case <-cancelled:
			_ = a.send(map[string]any{"version": Version, "method": "control", "id": "lifecycle-cancel", "kind": "cancel"})
			cancelled = nil
			timer.Reset(5 * time.Second)
		case <-timer.C:
			return p.Outcome{}, &p.ExecutionError{Code: "provider_timeout"}
		case f, ok := <-frames:
			if !ok {
				if lastDiagnostic != "" {
					return p.Outcome{}, &p.ExecutionError{Code: lastDiagnostic}
				}
				return p.Outcome{}, &p.ExecutionError{Code: "provider_stream_closed"}
			}
			switch f.Type {
			case "activity":
				if in.Activity != nil {
					if e = in.Activity(); e != nil {
						return p.Outcome{}, e
					}
				}
			case "protocol_error":
				return p.Outcome{}, &p.ExecutionError{Code: "provider_protocol_error"}
			case "diagnostic":
				code := p.NativeDiagnosticCode(f.Code)
				lastDiagnostic = code
				if code == "" {
					return p.Outcome{}, p.ErrInvalid
				}
				if in.Observe != nil {
					if e = in.Observe(p.Result{OutputSource: "system", Phase: "provider_error", NativeSession: r.Session, NativeRun: r.Run, ErrorCode: code}); e != nil {
						return p.Outcome{}, e
					}
				}
			case "error":
				if lastDiagnostic != "" {
					return p.Outcome{}, &p.ExecutionError{Code: lastDiagnostic}
				}
				return p.Outcome{}, &p.ExecutionError{Code: "provider_native_error"}
			case "control":
				a.mu.Lock()
				ch := a.replies[f.ID]
				a.mu.Unlock()
				if ch != nil {
					select {
					case ch <- f.OK:
					default:
					}
				}
			case "tool_cancel":
				if cancel := calls[f.ID]; cancel != nil {
					cancel()
				}
			case "tool_call":
				if f.ID == "" || len(f.ID) > 256 || len(calls) >= 256 {
					return p.Outcome{}, p.ErrInvalid
				}
				// A repeated native call ID only reads its durable receipt. Unknown writes
				// never repeat a host tool; a fresh agent uses that tool's recovery handle.
				if calls[f.ID] != nil {
					s.mu.Lock()
					old, exists := s.journal.Tools[p.Key(r.Task, r.Attempt, f.ID)]
					s.mu.Unlock()
					if !exists || old.Fingerprint != p.Key(f.Name, string(f.Arguments)) {
						return p.Outcome{}, p.ErrConflict
					}
					if old.Done {
						if e = a.send(map[string]any{"version": Version, "method": "tool_result", "id": f.ID, "value": old.Value, "error": old.Error}); e != nil {
							return p.Outcome{}, p.ErrUnavailable
						}
					}
					continue
				}
				callCtx, cancel := context.WithCancel(toolCtx)
				calls[f.ID] = cancel
				workers.Go(func() {
					defer cancel()
					value, code := s.callTool(callCtx, r, f, tools[f.Name])
					_ = a.send(map[string]any{"version": Version, "method": "tool_result", "id": f.ID, "value": value, "error": code})
				})
			case "running":
				s.mu.Lock()
				e = s.update(func(j *journal) error {
					v := j.Receipts[r.Task]
					v.Phase = "running"
					j.Receipts[r.Task] = v
					vss := j.Sessions[r.Scope]
					vss.Started = true
					j.Sessions[r.Scope] = vss
					return nil
				})
				s.mu.Unlock()
				if e != nil {
					return p.Outcome{}, e
				}
				// CLI init is configuration evidence, not proof of the serving model.
				if in.Observe != nil {
					if e = in.Observe(p.Result{Phase: "running", NativeSession: r.Session, NativeRun: r.Run}); e != nil {
						return p.Outcome{}, e
					}
				}
			case "model":
				if f.Model == "" {
					return p.Outcome{}, p.ErrUnavailable
				}
				if in.Observe != nil {
					if e = in.Observe(p.Result{Phase: "running", NativeSession: r.Session, NativeRun: r.Run, Model: f.Model}); e != nil {
						return p.Outcome{}, e
					}
				}
			case "progress":
				lastDiagnostic = ""
				if f.Model == "" || strings.TrimSpace(f.Text) == "" || len(f.Text) > 6000 {
					return p.Outcome{}, p.ErrInvalid
				}
				if in.Observe != nil {
					if e = in.Observe(p.Result{OutputSource: "model", Phase: "running", NativeSession: r.Session, NativeRun: r.Run, Model: f.Model, Progress: f.Text}); e != nil {
						return p.Outcome{}, e
					}
				}
			case "result":
				proof, err := s.readEvidence(r, in.Workspace)
				if err != nil || f.Evidence == nil || p.Fingerprint(proof) != p.Fingerprint(*f.Evidence) {
					return p.Outcome{}, p.ErrUnavailable
				}
				return s.commitOutcome(r, proof.Outcome)
			default:
				return p.Outcome{}, p.ErrUnavailable
			}
		}
	}
}
func (s *Provider) callTool(ctx context.Context, r receipt, f frame, t port.Tool) (json.RawMessage, string) {
	key := p.Key(r.Task, r.Attempt, f.ID)
	fingerprint := p.Key(f.Name, string(f.Arguments))
	s.mu.Lock()
	if old, ok := s.journal.Tools[key]; ok {
		s.mu.Unlock()
		if old.Fingerprint != fingerprint {
			return nil, "tool_conflict"
		}
		if old.Done {
			return old.Value, old.Error
		}
		return nil, "tool_requires_reconciliation"
	}
	e := s.update(func(j *journal) error { j.Tools[key] = toolReceipt{Fingerprint: fingerprint}; return nil })
	s.mu.Unlock()
	if e != nil {
		return nil, "tool_evidence_unavailable"
	}
	value := json.RawMessage(`null`)
	code := "tool_unavailable"
	if t != nil {
		func() {
			defer func() {
				if recover() != nil {
					code = "tool_failed"
				}
			}()
			v, err := t.Call(ctx, port.ToolCall{ID: f.ID, Arguments: f.Arguments})
			if err == nil && json.Valid(v) && len(v) <= p.MaxPayload {
				value = v
				code = ""
			} else {
				code = "tool_failed"
			}
		}()
	}
	s.mu.Lock()
	e = s.update(func(j *journal) error {
		j.Tools[key] = toolReceipt{Fingerprint: fingerprint, Done: true, Value: value, Error: code}
		return nil
	})
	s.mu.Unlock()
	if e != nil {
		return nil, "tool_requires_reconciliation"
	}
	return value, code
}
func (s *Provider) Control(ctx context.Context, in port.Invocation, c p.Control) error {
	if e := s.validate(in); e != nil {
		return e
	}
	if c.Kind != "cancel" {
		return p.ErrUnsupported
	}
	if c.ID == "" || len(c.ID) > 256 {
		return p.ErrInvalid
	}
	s.mu.Lock()
	a := s.active[in.Task.ID]
	r, ok := s.journal.Receipts[in.Task.ID]
	s.mu.Unlock()
	if a == nil || !ok || r.Attempt != in.Task.Attempt || r.Fingerprint != p.Fingerprint(in.Task.Request) {
		return p.ErrConflict
	}
	select {
	case <-a.ready:
	case <-a.done:
		return p.ErrConflict
	case <-ctx.Done():
		return ctx.Err()
	}
	a.mu.Lock()
	ch := a.replies[c.ID]
	fresh := ch == nil
	if fresh {
		ch = make(chan bool, 1)
		a.replies[c.ID] = ch
	}
	a.mu.Unlock()
	if fresh {
		if e := a.send(map[string]any{"version": Version, "method": "control", "id": c.ID, "kind": "cancel"}); e != nil {
			return p.ErrUnavailable
		}
	}
	select {
	case ok := <-ch:
		if !ok {
			return p.ErrConflict
		}
		select {
		case ch <- ok:
		default:
		}
		return nil
	case <-a.done:
		// A stop acknowledgement can arrive immediately before terminal proof.
		select {
		case ok := <-ch:
			if ok {
				return nil
			}
		default:
		}
		return p.ErrConflict
	case <-ctx.Done():
		return ctx.Err()
	}
}

var _ port.Provider = (*Provider)(nil)
var _ port.AgentManager = (*Provider)(nil)
var _ port.Reconciler = (*Provider)(nil)
