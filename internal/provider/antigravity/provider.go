package antigravity

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/textstream"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const Capability = "agent.antigravity.turn.v1"

const (
	journalVersion = "hb.antigravity.v1"
	maxPromptBytes = 256 << 10
	maxScanBytes   = 8 << 20
)

type Config struct {
	ID             string           `json:"id"`
	HistoryDir     string           `json:"history_dir,omitempty"`
	Binary         string           `json:"binary"`
	StateDir       string           `json:"state_dir"`
	Model          p.ModelSelection `json:"model,omitempty"`
	TimeoutSeconds int              `json:"timeout_seconds,omitempty"`
	Resources      []p.Resource     `json:"resources,omitempty"`
}

type conversation struct {
	ID        string           `json:"id"`
	Scope     string           `json:"scope"`
	Workspace string           `json:"workspace"`
	Session   string           `json:"session"`
	Model     p.ModelSelection `json:"model,omitempty"`
	Usage     json.RawMessage  `json:"usage,omitempty"`
	Updated   int64            `json:"updated"`
}

type receipt struct {
	Task        string   `json:"task"`
	Attempt     string   `json:"attempt"`
	Fingerprint string   `json:"fingerprint"`
	State       p.State  `json:"state"`
	Result      p.Result `json:"result"`
	Updated     int64    `json:"updated"`
}

type modelChange struct {
	Fingerprint string          `json:"fingerprint"`
	Response    p.AgentResponse `json:"response"`
}

type quotaObservation struct {
	Provider   string `json:"provider"`
	State      string `json:"state"`
	ObservedAt int64  `json:"observed_at"`
	ResetAt    int64  `json:"reset_at,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

type journal struct {
	Version       string                  `json:"version"`
	Conversations map[string]conversation `json:"conversations"`
	Receipts      map[string]receipt      `json:"receipts"`
	ModelChanges  map[string]modelChange  `json:"model_changes,omitempty"`
	Quota         *quotaObservation       `json:"quota,omitempty"`
}

type activeRun struct {
	scope     string
	cancel    context.CancelFunc
	done      chan struct{}
	task      string
	attempt   string
	session   string
	workspace string
}

type Provider struct {
	config         Config
	version        string
	lock           *os.File
	mu             sync.Mutex
	journal        journal
	active         map[string]*activeRun
	catalogCache   modelcatalog.Catalog
	catalogExpires time.Time
}

func New(raw []byte) (port.Provider, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.ID == "" || !filepath.IsAbs(c.Binary) || !filepath.IsAbs(c.StateDir) {
		return nil, p.ErrInvalid
	}
	if c.HistoryDir != "" && !filepath.IsAbs(c.HistoryDir) {
		return nil, p.ErrInvalid
	}
	if c.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 3600
	}
	if c.TimeoutSeconds < 1 || c.TimeoutSeconds > 86400 {
		return nil, p.ErrInvalid
	}
	if os.MkdirAll(c.StateDir, 0o700) != nil {
		return nil, p.ErrUnavailable
	}
	info, err := os.Lstat(c.StateDir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return nil, p.ErrInvalid
	}
	probe, stopProbe := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopProbe()
	version, err := exec.CommandContext(probe, c.Binary, "--version").Output()
	if err != nil {
		return nil, p.ErrUnavailable
	}
	lock, err := os.OpenFile(filepath.Join(c.StateDir, "owner.lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, p.ErrUnavailable
	}
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		lock.Close()
		return nil, p.ErrConflict
	}
	s := &Provider{
		config:  c,
		version: strings.TrimSpace(string(version)),
		lock:    lock,
		journal: journal{Version: journalVersion, Conversations: map[string]conversation{}, Receipts: map[string]receipt{}},
		active:  map[string]*activeRun{},
	}
	path := filepath.Join(c.StateDir, "state.json")
	if _, err := os.Lstat(path); err == nil {
		raw, err := privatefile.ReadLimited(path, 64<<20)
		if err != nil || json.Unmarshal(raw, &s.journal) != nil || s.journal.Version != journalVersion || s.journal.Conversations == nil || s.journal.Receipts == nil {
			s.Close()
			return nil, p.ErrInvalid
		}
	} else if !os.IsNotExist(err) {
		s.Close()
		return nil, p.ErrUnavailable
	}
	if s.saveLocked() != nil {
		s.Close()
		return nil, p.ErrUnavailable
	}
	return s, nil
}

func (s *Provider) saveLocked() error {
	raw, err := json.Marshal(s.journal)
	if err != nil || len(raw) > 64<<20 {
		return p.ErrUnavailable
	}
	return privatefile.Write(filepath.Join(s.config.StateDir, "state.json"), raw)
}

func (s *Provider) Close() error {
	s.mu.Lock()
	for _, r := range s.active {
		r.cancel()
	}
	s.active = map[string]*activeRun{}
	s.mu.Unlock()
	if s.lock != nil {
		_ = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
		err := s.lock.Close()
		s.lock = nil
		return err
	}
	return nil
}

func (s *Provider) SupportsContext() bool { return true }

func (s *Provider) Descriptor() p.Provider {
	return p.Provider{ID: s.config.ID, Management: p.AgentVersion, Capabilities: []p.Capability{{
		RequiresWorkspacePath: true,
		ID:                    Capability,
		Kind:                  "agent",
		Controls:              []string{"cancel"},
		Resources:             s.config.Resources,
		InputSchema:           json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"},"images":{"type":"array","items":{"type":"string"}},"files":{"type":"array","items":{"type":"string"}}},"required":["text"],"additionalProperties":false}`),
	}}}
}

func (s *Provider) sessionKey(origin p.Origin, workspace, session, task string) string {
	if session == "" {
		session = "task:" + task
	}
	return p.Key(p.Fingerprint(origin), workspace, session)
}

func (s *Provider) conversation(key string) conversation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.journal.Conversations[key]
}

func (s *Provider) saveConversation(key string, v conversation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	v.Model = s.journal.Conversations[key].Model
	s.journal.Conversations[key] = v
	return s.saveLocked()
}

func (s *Provider) modelFor(key string) p.ModelSelection {
	c := s.conversation(key)
	if c.Model.Model != "" {
		return c.Model
	}
	return s.config.Model
}

func (s *Provider) Execute(ctx context.Context, in port.Invocation) (p.Outcome, error) {
	if in.Task.Request.Target.Provider != s.config.ID || in.Task.Request.Target.Capability != Capability || in.Task.Attempt == "" {
		return p.Outcome{}, p.ErrForbidden
	}
	if !filepath.IsAbs(in.Workspace) || filepath.Clean(in.Workspace) != in.Workspace || in.Task.Request.WorkspacePath != "" && in.Task.Request.WorkspacePath != in.Workspace {
		return p.Outcome{}, p.ErrForbidden
	}
	actual, e := filepath.EvalSymlinks(in.Workspace)
	info, statErr := os.Stat(in.Workspace)
	if e != nil || actual != in.Workspace || statErr != nil || !info.IsDir() {
		return p.Outcome{}, p.ErrForbidden
	}
	var input struct {
		Text   string            `json:"text"`
		Images []json.RawMessage `json:"images"`
		Files  []json.RawMessage `json:"files"`
	}
	d := json.NewDecoder(bytes.NewReader(in.Task.Request.Input))
	d.DisallowUnknownFields()
	if d.Decode(&input) != nil || d.Decode(new(any)) != io.EOF || strings.TrimSpace(input.Text) == "" {
		return p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "antigravity_invalid_input"}}, nil
	}
	if len(input.Images) > 0 || len(input.Files) > 0 {
		return p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "antigravity_attachments_unsupported", Output: json.RawMessage(`{"text":"当前 Antigravity 适配器只支持文本任务；图片和文件未提交。"}`)}}, nil
	}
	key := s.sessionKey(in.Task.Request.Origin, in.Workspace, in.Task.Request.Session, in.Task.ID)
	s.mu.Lock()
	if prior, ok := s.journal.Receipts[in.Task.ID]; ok {
		if prior.Attempt != in.Task.Attempt || prior.Fingerprint != p.Fingerprint(in.Task.Request) {
			s.mu.Unlock()
			return p.Outcome{}, p.ErrConflict
		}
		if prior.State.Terminal() {
			s.mu.Unlock()
			return p.Outcome{State: prior.State, Result: prior.Result}, nil
		}
		if !prior.State.Terminal() {
			s.mu.Unlock()
			return p.Outcome{}, p.ErrConflict
		}
	}
	if _, busy := s.active[in.Task.ID]; busy {
		s.mu.Unlock()
		return p.Outcome{}, p.ErrConflict
	}
	s.mu.Unlock()
	conv := s.conversation(key)
	if !boundConversation(conv, key, in.Workspace, in.Task.Request.Session) {
		return p.Outcome{}, p.ErrForbidden
	}
	conv.Scope, conv.Workspace, conv.Session = key, in.Workspace, in.Task.Request.Session
	model := s.modelFor(key)
	prompt := in.Prompt(input.Text)
	if len(prompt) > maxPromptBytes {
		out := p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "antigravity_prompt_too_large", Output: json.RawMessage(`{"text":"任务上下文超过 Antigravity 适配器的单次文本上限，未调用模型。"}`)}}
		s.commit(in, key, conv, &out)
		return out, nil
	}
	runCtx, cancel := context.WithTimeout(ctx, time.Duration(s.config.TimeoutSeconds)*time.Second)
	defer cancel()
	args := []string{"--print", prompt, "--output-format", "stream-json", "--dangerously-skip-permissions"}
	if conv.ID != "" {
		args = append(args, "--conversation", conv.ID)
	}
	if model.Model != "" {
		args = append(args, "--model", model.Model)
	}
	if model.Effort != "" {
		args = append(args, "--effort", model.Effort)
	}
	cmd := exec.Command(s.config.Binary, args...)
	cmd.Dir = in.Workspace
	cmd.Env = environment()
	cmd.Stderr = io.Discard
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	run := &activeRun{scope: key, cancel: cancel, done: make(chan struct{}), task: in.Task.ID, attempt: in.Task.Attempt, session: in.Task.Request.Session, workspace: in.Workspace}
	s.mu.Lock()
	if old, ok := s.journal.Receipts[in.Task.ID]; ok {
		s.mu.Unlock()
		if old.Attempt == in.Task.Attempt && old.Fingerprint == p.Fingerprint(in.Task.Request) && old.State.Terminal() {
			return p.Outcome{State: old.State, Result: old.Result}, nil
		}
		return p.Outcome{}, p.ErrConflict
	}
	for _, active := range s.active {
		if active.scope == key {
			s.mu.Unlock()
			return p.Outcome{}, p.ErrConflict
		}
	}
	s.journal.Receipts[in.Task.ID] = receipt{Task: in.Task.ID, Attempt: in.Task.Attempt, Fingerprint: p.Fingerprint(in.Task.Request), State: p.Running, Updated: time.Now().UnixMilli()}
	s.active[in.Task.ID] = run
	saveErr := s.saveLocked()
	s.mu.Unlock()
	if saveErr != nil {
		s.mu.Lock()
		delete(s.active, in.Task.ID)
		s.mu.Unlock()
		return p.Outcome{}, p.ErrUnavailable
	}
	defer func() {
		s.mu.Lock()
		delete(s.active, in.Task.ID)
		s.mu.Unlock()
		close(run.done)
	}()
	if err := cmd.Start(); err != nil {
		s.mu.Lock()
		delete(s.active, in.Task.ID)
		delete(s.journal.Receipts, in.Task.ID)
		_ = s.saveLocked()
		s.mu.Unlock()
		return p.Outcome{}, p.ErrUnavailable
	}
	stream := &streamState{}
	var scanErr error
	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		scan := bufio.NewScanner(stdout)
		scan.Buffer(make([]byte, 64<<10), maxScanBytes)
		for scan.Scan() {
			previous := conv.ID
			if scanErr = stream.consume(scan.Bytes(), in, &conv); scanErr != nil {
				return
			}
			if conv.ID != "" && (previous != conv.ID || stream.init != nil && !stream.bound) {
				if scanErr = s.saveConversation(key, conv); scanErr != nil {
					return
				}
				stream.bound = true
			}
		}
		if scan.Err() != nil {
			scanErr = &p.ExecutionError{Code: "provider_protocol_error"}
		}
	}()
	select {
	case <-runCtx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-scanDone
		_ = cmd.Wait()
		out := p.Outcome{State: p.Cancelled, Result: p.Result{OutputSource: "system", ErrorCode: "antigravity_cancelled", Output: json.RawMessage(`{"text":"Antigravity 任务已停止。"}`)}}
		s.commit(in, key, conv, &out)
		return out, nil
	case <-scanDone:
		if scanErr != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
			return p.Outcome{}, scanErr
		}
		_ = cmd.Wait()
	}
	if stream.result == nil {
		s.mu.Lock()
		r := s.journal.Receipts[in.Task.ID]
		r.State, r.Updated = p.Unknown, time.Now().UnixMilli()
		s.journal.Receipts[in.Task.ID] = r
		_ = s.saveLocked()
		s.mu.Unlock()
		return p.Outcome{}, p.ErrUnavailable
	}
	out := stream.outcome(conv)
	s.observeQuota(out, stream.result.Result.Error)
	if out.Result.ErrorCode == "antigravity_model_selection_invalid" || out.Result.ErrorCode == "antigravity_model_effort_conflict" {
		s.mu.Lock()
		s.catalogCache = modelcatalog.Catalog{}
		s.catalogExpires = time.Time{}
		s.mu.Unlock()
	}
	s.commit(in, key, conv, &out)
	return out, nil
}

func environment() []string {
	keep := []string{"HOME", "PATH", "LANG", "LC_ALL", "TMPDIR", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "NO_COLOR", "TERM"}
	env := make([]string, 0, len(keep)+2)
	for _, key := range keep {
		if value := os.Getenv(key); value != "" {
			env = append(env, key+"="+value)
		}
	}
	if len(env) == 0 {
		env = append(env, "PATH=/usr/local/bin:/usr/bin:/bin")
	}
	return env
}

func (s *Provider) commit(in port.Invocation, key string, conv conversation, out *p.Outcome) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if out.State.Terminal() {
		s.journal.Receipts[in.Task.ID] = receipt{Task: in.Task.ID, Attempt: in.Task.Attempt, Fingerprint: p.Fingerprint(in.Task.Request), State: out.State, Result: out.Result, Updated: time.Now().UnixMilli()}
	}
	if conv.ID != "" {
		conv.Model = s.journal.Conversations[key].Model
		conv.Updated = time.Now().UnixMilli()
		if len(out.Result.Usage) > 0 {
			conv.Usage = append(json.RawMessage(nil), out.Result.Usage...)
		}
		s.journal.Conversations[key] = conv
	}
	_ = s.saveLocked()
}

func (s *Provider) Control(ctx context.Context, in port.Invocation, c p.Control) error {
	if c.Kind != "cancel" || c.ID == "" || len(c.ID) > 256 || in.Task.ID == "" {
		return p.ErrInvalid
	}
	s.mu.Lock()
	run := s.active[in.Task.ID]
	s.mu.Unlock()
	if run == nil || run.attempt != in.Task.Attempt {
		return p.ErrConflict
	}
	run.cancel()
	select {
	case <-run.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

type usage struct {
	InputTokens  int64 `json:"input_tokens"`
	OutputTokens int64 `json:"output_tokens"`
	Thinking     int64 `json:"thinking_tokens"`
	CacheRead    int64 `json:"cache_read_tokens"`
	TotalTokens  int64 `json:"total_tokens"`
}

type streamEvent struct {
	Event          string `json:"event"`
	ConversationID string `json:"conversation_id"`
	Init           *struct {
		Model          string `json:"model"`
		CWD            string `json:"cwd"`
		PermissionMode string `json:"permission_mode"`
	} `json:"init"`
	Step *struct {
		ConversationID string `json:"conversation_id"`
		State          string `json:"state"`
		StepType       string `json:"step_type"`
		StepIndex      *int   `json:"step_index"`
		TextDelta      string `json:"text_delta"`
		Usage          *usage `json:"usage"`
	} `json:"step_update"`
	Result *struct {
		ConversationID string `json:"conversation_id"`
		Status         string `json:"status"`
		Response       string `json:"response"`
		Error          string `json:"error"`
		Usage          *usage `json:"usage"`
	} `json:"result"`
}

type streamState struct {
	preview textstream.Stream
	bound   bool
	init    *streamEvent
	result  *streamEvent
	last    *usage
}

func (s *streamState) consume(line []byte, in port.Invocation, conv *conversation) error {
	var event streamEvent
	if json.Unmarshal(line, &event) != nil {
		return &p.ExecutionError{Code: "provider_protocol_error"}
	}
	id := event.ConversationID
	switch event.Event {
	case "init":
		if event.Init == nil || !p.ValidContextID(id) || event.Init.CWD != "" && event.Init.CWD != in.Workspace {
			return p.ErrForbidden
		}
	case "step_update":
		if event.Step == nil {
			return &p.ExecutionError{Code: "provider_protocol_error"}
		}
		if id == "" {
			id = event.Step.ConversationID
		}
	case "result":
		if event.Result == nil {
			return &p.ExecutionError{Code: "provider_protocol_error"}
		}
		if id == "" {
			id = event.Result.ConversationID
		}
	default:
		return nil
	}
	if id != "" {
		if !p.ValidContextID(id) || conv.ID != "" && conv.ID != id {
			return p.ErrConflict
		}
		conv.ID = id
	}
	if in.Activity != nil {
		if err := in.Activity(); err != nil {
			return err
		}
	}
	switch event.Event {
	case "init":
		s.init = &event
		if in.Observe != nil {
			return in.Observe(p.Result{Phase: "running", NativeSession: conv.ID, NativeRun: in.Task.Attempt, Model: event.Init.Model})
		}
	case "step_update":
		if event.Step.StepType == "agent_response" && event.Step.StepIndex != nil && *event.Step.StepIndex >= 0 {
			s.preview.Observe = func(r p.Result) error {
				r.NativeSession, r.NativeRun, r.Model = conv.ID, in.Task.Attempt, streamModel(s.init)
				if in.Observe != nil {
					return in.Observe(r)
				}
				return nil
			}
			if err := s.preview.Append(fmt.Sprint(*event.Step.StepIndex), event.Step.TextDelta, event.Step.State == "DONE"); err != nil {
				return err
			}
		}
		if event.Step.Usage != nil {
			s.last = event.Step.Usage
		}
	case "result":
		if err := s.preview.Flush(); err != nil {
			return err
		}
		s.result = &event
	}
	return nil
}

func streamModel(e *streamEvent) string {
	if e != nil && e.Init != nil {
		return e.Init.Model
	}
	return ""
}

func (s *streamState) outcome(conv conversation) p.Outcome {
	model := streamModel(s.init)
	result := s.result.Result
	status := strings.ToUpper(strings.TrimSpace(result.Status))
	out := p.Outcome{Result: p.Result{NativeSession: conv.ID, NativeRun: conv.ID, Model: model, Usage: usageJSON(result.Usage, s.last)}}
	if status == "SUCCESS" {
		out.State = p.Succeeded
		out.Result.OutputSource = "model"
		out.Result.Output, _ = json.Marshal(map[string]string{"text": result.Response})
		return out
	}
	out.State = p.Failed
	out.Result.OutputSource = "system"
	out.Result.ErrorCode = "antigravity_" + strings.ToLower(status)
	diagnostic, _, _ := strings.Cut(strings.TrimSpace(result.Error), "\n")
	if strings.HasPrefix(diagnostic, "invalid model selection (") {
		out.Result.ErrorCode = "antigravity_model_selection_invalid"
		text := "Antigravity 拒绝了所选模型或思考强度。"
		if strings.Contains(diagnostic, " conflicts with --effort=") {
			out.Result.ErrorCode = "antigravity_model_effort_conflict"
			text = "所选 Antigravity 模型版本与指定的思考强度冲突。"
		}
		out.Result.Output, _ = json.Marshal(map[string]string{"text": text + "请用 /models 重新选择模型，使用自动或该版本标明的强度。"})
		return out
	}
	lower := strings.ToLower(diagnostic)
	if strings.Contains(lower, "quota reached") || strings.Contains(lower, "resource_exhausted") ||
		strings.Contains(lower, "too many requests") || strings.Contains(lower, "http 429") {
		out.Result.ErrorCode = "antigravity_quota_exhausted"
		text := "Antigravity 免费额度已用尽或当前请求被限流"
		if reset := quotaReset(diagnostic); reset != "" {
			text += "；上游提示约 " + reset + " 后重置"
		}
		text += "。请等待额度重置或升级账户；切换 Agent 不会增加额度。"
		out.Result.Output, _ = json.Marshal(map[string]string{"text": text})
		return out
	}
	if diagnostic != "" {
		if len(diagnostic) > 500 {
			diagnostic = diagnostic[:500] + "…"
		}
		out.Result.Output, _ = json.Marshal(map[string]string{"text": "Antigravity 返回错误：" + diagnostic})
	}
	if out.Result.Output == nil && strings.TrimSpace(result.Response) != "" {
		out.Result.Output, _ = json.Marshal(map[string]string{"text": result.Response})
	}
	return out
}

func quotaReset(diagnostic string) string {
	const marker = "resets in "
	i := strings.Index(strings.ToLower(diagnostic), marker)
	if i < 0 {
		return ""
	}
	rest := diagnostic[i+len(marker):]
	if end := strings.IndexAny(rest, ".;,)\n"); end >= 0 {
		rest = rest[:end]
	}
	return strings.TrimSpace(rest)
}

// observeQuota keeps the last quota fact reported by the native CLI. This is
// not a live balance: Antigravity has no usage subcommand, so a successful
// request proves "ok" while a 429 carries the upstream reset hint.
func (s *Provider) observeQuota(out p.Outcome, diagnostic string) {
	now := time.Now()
	observation := quotaObservation{Provider: s.config.ID, ObservedAt: now.Unix()}
	switch {
	case out.Result.ErrorCode == "antigravity_quota_exhausted":
		observation.State = "exhausted"
		detail, _, _ := strings.Cut(strings.TrimSpace(diagnostic), "\n")
		if len(detail) > 500 {
			detail = detail[:500] + "…"
		}
		observation.Detail = detail
		if reset := quotaReset(detail); reset != "" {
			if duration, err := time.ParseDuration(reset); err == nil {
				observation.ResetAt = now.Add(duration).Unix()
			}
		}
	case out.State == p.Succeeded:
		observation.State = "ok"
	default:
		return
	}
	s.mu.Lock()
	s.journal.Quota = &observation
	_ = s.saveLocked()
	s.mu.Unlock()
}

func usageJSON(total, last *usage) json.RawMessage {
	if total == nil && last == nil {
		return nil
	}
	convert := func(u *usage) map[string]any {
		if u == nil {
			return nil
		}
		return map[string]any{"inputTokens": u.InputTokens, "outputTokens": u.OutputTokens, "cachedInputTokens": u.CacheRead, "totalTokens": u.TotalTokens}
	}
	raw, _ := json.Marshal(map[string]any{"inputTokens": firstUsage(total, last).InputTokens, "outputTokens": firstUsage(total, last).OutputTokens, "cachedInputTokens": firstUsage(total, last).CacheRead, "totalTokens": firstUsage(total, last).TotalTokens, "total": convert(total), "last": convert(last)})
	return raw
}

func firstUsage(total, last *usage) usage {
	if total != nil {
		return *total
	}
	if last != nil {
		return *last
	}
	return usage{}
}

func (s *Provider) Manage(ctx context.Context, op p.AgentOperation, workspace string) (p.AgentResponse, error) {
	if op.Version != p.AgentVersion || op.ID == "" || op.Origin.Validate() != nil || op.Target.Provider != s.config.ID || op.Target.Capability != Capability || op.Workspace == "" || workspace == "" || op.Session == "" {
		return p.AgentResponse{}, p.ErrInvalid
	}
	key := s.sessionKey(op.Origin, workspace, op.Session, "")
	switch op.Action {
	case "status":
		s.mu.Lock()
		conv := s.journal.Conversations[key]
		model := conv.Model
		if model.Model == "" {
			model = s.config.Model
		}
		phase := "idle"
		running := ""
		for _, r := range s.active {
			if r.session == op.Session && r.workspace == workspace {
				phase = "running"
				if rec, ok := s.journal.Receipts[r.task]; ok {
					running = rec.Result.Model
				}
			}
		}
		var quota *quotaObservation
		if s.journal.Quota != nil {
			copy := *s.journal.Quota
			quota = &copy
		}
		s.mu.Unlock()
		data := map[string]any{"phase": phase, "native_session": conv.ID, "next_model": model, "effective_model": model, "running_model": running, "usage": conv.Usage, "protocol_version": "antigravity-cli/" + s.version, "applies": "next_turn"}
		if quota != nil {
			data["quota"] = quota
			if quota.State == "exhausted" {
				data["phase"] = "quota_exhausted"
			}
		}
		return response(data)
	case "models":
		catalog, err := s.models(ctx, true)
		if err != nil {
			return p.AgentResponse{}, err
		}
		return response(catalog)
	case "usage":
		s.mu.Lock()
		conv := s.journal.Conversations[key]
		var quota *quotaObservation
		if s.journal.Quota != nil {
			copy := *s.journal.Quota
			quota = &copy
		}
		s.mu.Unlock()
		data := map[string]any{"usage": conv.Usage, "rate_limits_available": false}
		if quota != nil {
			data["quota"] = quota
		}
		return response(data)
	case "model":
		return s.manageModel(ctx, op, key)
	case "reset":
		s.mu.Lock()
		delete(s.journal.Conversations, key)
		err := s.saveLocked()
		s.mu.Unlock()
		if err != nil {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return response(map[string]any{"reset": true})
	default:
		return p.AgentResponse{}, p.ErrUnsupported
	}
}

func response(v any) (p.AgentResponse, error) {
	raw, err := json.Marshal(v)
	if err != nil || len(raw) > p.MaxPayload {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
}

func (s *Provider) manageModel(ctx context.Context, op p.AgentOperation, key string) (p.AgentResponse, error) {
	var args struct {
		p.ModelSelection
		Exact bool `json:"exact"`
	}
	d := json.NewDecoder(bytes.NewReader(op.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF {
		return p.AgentResponse{}, p.ErrInvalid
	}
	if args.Model == "" {
		return response(map[string]any{"next_model": s.modelFor(key), "applies": "next_turn"})
	}
	id, fingerprint := p.Key(key, op.ID), p.Fingerprint(op)
	s.mu.Lock()
	prior, found := s.journal.ModelChanges[id]
	s.mu.Unlock()
	if found {
		return prior.result(fingerprint)
	}
	catalog, err := s.models(ctx, false)
	if err != nil {
		return p.AgentResponse{}, err
	}
	requested, selected, err := catalog.Resolve(args.ModelSelection, args.Exact)
	if err != nil {
		return p.AgentResponse{}, err
	}
	data := map[string]any{"next_model": selected, "applies": "next_turn"}
	if selected != requested {
		data["adjusted_from"] = requested
	}
	result, err := response(data)
	if err != nil {
		return p.AgentResponse{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if prior, found := s.journal.ModelChanges[id]; found {
		return prior.result(fingerprint)
	}
	previous, hadConversation := s.journal.Conversations[key]
	updated := previous
	updated.Model = selected
	s.journal.Conversations[key] = updated
	if s.journal.ModelChanges == nil {
		s.journal.ModelChanges = make(map[string]modelChange)
	}
	s.journal.ModelChanges[id] = modelChange{Fingerprint: fingerprint, Response: result}
	if err := s.saveLocked(); err != nil {
		delete(s.journal.ModelChanges, id)
		if hadConversation {
			s.journal.Conversations[key] = previous
		} else {
			delete(s.journal.Conversations, key)
		}
		return p.AgentResponse{}, p.ErrUnavailable
	}
	return result, nil
}

func (m modelChange) result(fingerprint string) (p.AgentResponse, error) {
	if m.Fingerprint != fingerprint {
		return p.AgentResponse{}, p.ErrConflict
	}
	return m.Response, nil
}

const catalogCacheTTL = 10 * time.Minute

func (s *Provider) models(ctx context.Context, refresh bool) (modelcatalog.Catalog, error) {
	if !refresh {
		s.mu.Lock()
		cached := s.catalogCache
		expires := s.catalogExpires
		s.mu.Unlock()
		if len(cached.Models) > 0 && time.Now().Before(expires) {
			return cached, nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.config.Binary, "models")
	cmd.Env = environment()
	cmd.Stderr = io.Discard
	out, err := cmd.Output()
	if err != nil {
		return modelcatalog.Catalog{}, p.ErrUnavailable
	}
	catalog := modelcatalog.Catalog{Version: modelcatalog.Version, Source: "native_catalog", Selectable: true, Models: []modelcatalog.Entry{}}
	scan := bufio.NewScanner(bytes.NewReader(out))
	for scan.Scan() {
		line := strings.TrimSpace(scan.Text())
		if line == "" || strings.HasPrefix(strings.ToLower(line), "fetching") {
			continue
		}
		parts := strings.SplitN(line, "\t", 2)
		id, name := strings.TrimSpace(parts[0]), ""
		if len(parts) == 2 {
			name = strings.TrimSpace(parts[1])
		}
		if id == "" {
			continue
		}
		entry := modelcatalog.Entry{Model: id, Name: name, Default: id == s.config.Model.Model}
		if split := strings.LastIndexByte(id, '-'); split > 0 && strings.HasSuffix(strings.ToLower(name), " ("+id[split+1:]+")") {
			suffix := id[split+1:]
			switch suffix {
			case "low", "medium", "high", "xhigh", "max":
				entry.EffortFamily = id[:split]
				entry.DefaultEffort = suffix
				entry.Efforts = []modelcatalog.Effort{{Effort: suffix}}
			}
		}
		catalog.Models = append(catalog.Models, entry)
		if len(catalog.Models) >= 1000 {
			break
		}
	}
	if len(catalog.Models) == 0 {
		return modelcatalog.Catalog{}, p.ErrUnavailable
	}
	if err := catalog.Validate(); err != nil {
		return modelcatalog.Catalog{}, p.ErrUnavailable
	}
	s.mu.Lock()
	s.catalogCache = catalog
	s.catalogExpires = time.Now().Add(catalogCacheTTL)
	s.mu.Unlock()
	return catalog, nil
}
