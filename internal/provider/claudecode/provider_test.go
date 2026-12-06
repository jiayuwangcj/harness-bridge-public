package claudecode

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// The helper replaces only private IPC. Separate TypeScript tests exercise the
// locked real CLI + SDK + MCP using a loopback, synthetic Messages transport.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && filepath.Base(os.Args[1]) == "fake-worker" {
		fakeWorker()
		return
	}
	os.Exit(m.Run())
}
func fakeWorker() {
	if len(os.Args) > 2 && os.Args[2] == "--version" {
		runtime := "native"
		if len(os.Args) > 3 {
			runtime = os.Args[3]
		}
		fmt.Println(Version + " " + runtimeVersion(runtime))
		return
	}
	raw, _ := os.ReadFile(os.Args[1])
	var cfg map[string]string
	_ = json.Unmarshal(raw, &cfg)
	write := func(v map[string]any) { v["version"] = Version; _ = json.NewEncoder(os.Stdout).Encode(v) }
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), p.MaxPayload*2)
	if !scanner.Scan() {
		return
	}
	var c struct {
		Method, Task, Attempt, Fingerprint, Session, Run, Workspace, Evidence string
		Model                                                                 string
		Resume                                                                bool
		Text, Operation                                                       string
		Tools                                                                 []json.RawMessage
	}
	_ = json.Unmarshal(scanner.Bytes(), &c)
	file, _ := os.OpenFile(cfg["counter"], os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if file != nil {
		fmt.Fprintln(file, c.Method)
		if cfg["mode"] == "compact-env" {
			fmt.Fprintln(file, "compact="+os.Getenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW"))
		}
		file.Close()
	}
	if c.Method != "run" {
		return
	}
	if c.Operation == "compact" && (!c.Resume || c.Text != "/compact" || len(c.Tools) != 0) {
		return
	}
	if cwd, _ := os.Getwd(); cwd != c.Workspace || os.Getenv("ANTHROPIC_AUTH_TOKEN") != "fake-key" {
		return
	}
	proof := evidence{Version: Version, Task: c.Task, Attempt: c.Attempt, Fingerprint: c.Fingerprint, Workspace: c.Workspace, Session: c.Session, Run: c.Run, Outcome: p.Outcome{State: p.Succeeded, Result: p.Result{OutputSource: "model", Output: json.RawMessage(`{"text":"synthetic answer"}`), NativeSession: c.Session, NativeRun: c.Run, Model: c.Model, Usage: json.RawMessage(`{"inputTokens":9,"outputTokens":4}`)}}}
	finish := func(state p.State) {
		proof.Outcome.State = state
		_ = os.MkdirAll(filepath.Dir(c.Evidence), 0700)
		b, _ := json.Marshal(proof)
		_ = privatefile.Write(c.Evidence, b)
		if cfg["mode"] != "lost" {
			write(map[string]any{"type": "result", "evidence": proof})
		}
	}
	if cfg["mode"] == "invalid-frame" {
		fmt.Fprintln(os.Stdout, "private invalid frame")
		for scanner.Scan() {
		}
		return
	}
	if cfg["mode"] == "unknown" {
		return
	}
	write(map[string]any{"type": "running", "model": c.Model})
	if cfg["mode"] == "activity" {
		for range 10 {
			write(map[string]any{"type": "activity"})
		}
	}
	if cfg["mode"] == "progress" || cfg["mode"] == "invalid-progress" {
		text := "Checking the synthetic workspace."
		if cfg["mode"] == "invalid-progress" {
			text = strings.Repeat("x", 6001)
		}
		write(map[string]any{"type": "progress", "model": c.Model, "text": text})
	}
	if cfg["mode"] == "tool" {
		write(map[string]any{"type": "tool_call", "id": "native-call", "name": "synthetic_tool", "arguments": map[string]any{}})
	}
	if cfg["mode"] == "blocked" || cfg["mode"] == "tool" {
		for scanner.Scan() {
			var v struct{ Method, ID, Kind string }
			_ = json.Unmarshal(scanner.Bytes(), &v)
			if v.Method == "control" {
				write(map[string]any{"type": "control", "id": v.ID, "ok": true})
				finish(p.Cancelled)
				return
			}
			if v.Method == "tool_result" && cfg["mode"] == "tool" {
				finish(p.Succeeded)
				return
			}
		}
		return
	}
	finish(p.Succeeded)
}
func fixture(t *testing.T, mode string) (*Provider, Config, port.Invocation, string) {
	t.Helper()
	root := t.TempDir()
	worker := filepath.Join(root, "fake-worker")
	counter := filepath.Join(root, "calls")
	b, _ := json.Marshal(map[string]string{"mode": mode, "counter": counter})
	if e := os.WriteFile(worker, b, 0600); e != nil {
		t.Fatal(e)
	}
	key := filepath.Join(root, "key")
	if e := os.WriteFile(key, []byte("fake-key"), 0600); e != nil {
		t.Fatal(e)
	}
	c := Config{ID: "claude-test", NodeBinary: os.Args[0], Worker: worker, StateDir: filepath.Join(root, "state"), KeyFile: key, BaseURL: "http://127.0.0.1:1234", Model: p.ModelSelection{Model: "synthetic-model"}, Models: []string{"synthetic-model", "second-model"}, TimeoutSeconds: 3}
	raw, _ := json.Marshal(c)
	provider, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	s := provider.(*Provider)
	t.Cleanup(func() { _ = s.Close() })
	workspace := filepath.Join(root, "workspace")
	if e := os.Mkdir(workspace, 0700); e != nil {
		t.Fatal(e)
	}
	in := port.Invocation{Workspace: workspace, Task: p.Task{ID: "task", Attempt: "attempt", Order: 1, Request: p.Request{Version: p.Version, RequestID: "fake-message", Origin: p.Origin{Frontend: "front", Platform: "fake", App: "app", Tenant: "tenant", Kind: "private", Chat: "chat", Actor: "actor"}, Target: p.Target{Node: "node", Provider: c.ID, Capability: Capability}, Workspace: "project", WorkspacePath: workspace, Session: "session", Input: json.RawMessage(`{"text":"synthetic request"}`)}}}
	return s, c, in, counter
}
func countCalls(path string) int { b, _ := os.ReadFile(path); return strings.Count(string(b), "run\n") }

func TestObservableProgressKeepsNativeIdentityAndDoesNotRepeatExecution(t *testing.T) {
	s, _, in, counter := fixture(t, "progress")
	var progress []p.Result
	in.Observe = func(r p.Result) error {
		if r.Progress != "" {
			progress = append(progress, r)
		}
		return nil
	}
	out, err := s.Execute(t.Context(), in)
	if err != nil || out.State != p.Succeeded || len(progress) != 1 {
		t.Fatal("observable commentary missing", err)
	}
	r := progress[0]
	if r.OutputSource != "model" || r.Phase != "running" || r.Model != "synthetic-model" || r.NativeSession != out.Result.NativeSession || r.NativeRun != out.Result.NativeRun || r.Output != nil {
		t.Fatal("commentary provenance/native identity lost")
	}
	if _, err = s.Reconcile(t.Context(), in); err != nil || countCalls(counter) != 1 || len(progress) != 1 {
		t.Fatal("reconciliation replayed model or commentary", err)
	}
}

func TestMalformedProgressCannotBecomeUserOutput(t *testing.T) {
	s, _, in, _ := fixture(t, "invalid-progress")
	in.Observe = func(r p.Result) error {
		if r.Progress != "" {
			t.Fatal("oversized commentary admitted")
		}
		return nil
	}
	if _, err := s.Execute(t.Context(), in); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("invalid commentary accepted", err)
	}
}

func TestFiveDirectoriesHaveIndependentNativeSessionsAndCancellation(t *testing.T) {
	s, config, base, counter := fixture(t, "blocked")
	s.config.TimeoutSeconds, config.TimeoutSeconds = 10, 10
	type started struct {
		index  int
		result p.Result
	}
	type completed struct {
		index   int
		outcome p.Outcome
		err     error
	}
	ready, done := make(chan started, 5), make(chan completed, 5)
	inputs := make([]port.Invocation, 5)
	for i := range inputs {
		in := base
		in.Workspace = filepath.Join(filepath.Dir(base.Workspace), fmt.Sprintf("directory-%d", i))
		if err := os.Mkdir(in.Workspace, 0700); err != nil {
			t.Fatal(err)
		}
		in.Task.ID, in.Task.Attempt = fmt.Sprintf("task-%d", i), fmt.Sprintf("attempt-%d", i)
		in.Task.Request.Workspace, in.Task.Request.WorkspacePath = fmt.Sprintf("project-%d", i), in.Workspace
		// Even if a caller reuses a logical session label, native histories stay
		// separate by canonical cwd and complete authorized invocation scope.
		in.Observe = func(r p.Result) error {
			if r.Phase == "running" {
				ready <- started{i, r}
			}
			return nil
		}
		inputs[i] = in
		go func() { out, err := s.Execute(t.Context(), in); done <- completed{i, out, err} }()
	}
	sessions, runs := map[string]bool{}, map[string]bool{}
	for range inputs {
		select {
		case v := <-ready:
			if v.result.NativeSession == "" || sessions[v.result.NativeSession] || v.result.NativeRun == "" || runs[v.result.NativeRun] {
				t.Fatal("concurrent directories share native identity")
			}
			sessions[v.result.NativeSession], runs[v.result.NativeRun] = true, true
		case <-time.After(5 * time.Second):
			t.Fatal("different directories could not execute concurrently")
		}
	}
	if err := s.Control(t.Context(), inputs[0], p.Control{ID: "stop-one-directory", Kind: "cancel"}); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-done:
		if v.index != 0 || v.err != nil || v.outcome.State != p.Cancelled {
			t.Fatal("cancellation reached wrong directory", v.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("directory cancellation blocked")
	}
	select {
	case <-done:
		t.Fatal("stopping one directory affected another")
	default:
	}
	for i := 1; i < len(inputs); i++ {
		if err := s.Control(t.Context(), inputs[i], p.Control{ID: fmt.Sprintf("cleanup-%d", i), Kind: "cancel"}); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		v := <-done
		if v.err != nil || v.outcome.State != p.Cancelled {
			t.Fatal("independent worker failed", v.err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(config)
	value, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	fresh := value.(*Provider)
	defer fresh.Close()
	for _, in := range inputs {
		out, err := fresh.Reconcile(t.Context(), in)
		if err != nil || out.State != p.Cancelled {
			t.Fatal("fresh manager lost directory proof", err)
		}
	}
	if countCalls(counter) != 5 {
		t.Fatal("recovery replayed a directory invocation")
	}
}
func operation(in port.Invocation, id, action string, args any) p.AgentOperation {
	b, _ := json.Marshal(args)
	return p.AgentOperation{Version: p.AgentVersion, ID: id, Origin: in.Task.Request.Origin, Target: in.Task.Request.Target, Workspace: in.Task.Request.Workspace, Session: in.Task.Request.Session, Action: action, Arguments: b}
}
func TestFreshManagerRecoversLostResponseWithoutExecutingAgain(t *testing.T) {
	s, c, in, counter := fixture(t, "lost")
	if _, e := s.Execute(t.Context(), in); !errors.Is(e, p.ErrUnavailable) {
		t.Fatal("expected lost response", e)
	}
	if countCalls(counter) != 1 {
		t.Fatal("unexpected initial native calls")
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(c)
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	fresh := v.(*Provider)
	defer fresh.Close()
	out, e := fresh.Reconcile(t.Context(), in)
	if e != nil || out.State != p.Succeeded || out.Result.NativeSession == "" {
		t.Fatal("fresh agent failed to recover proof", e)
	}
	if _, e = fresh.Execute(t.Context(), in); e != nil || countCalls(counter) != 1 {
		t.Fatal("lost response repeated native input", e)
	}
	if !fresh.journal.Sessions[scope(in.Task.Request, in.Workspace)].Started {
		t.Fatal("lost init prevented native session continuation")
	}
}
func TestUnknownNativeOutcomeRetainsSessionAndNeverReplays(t *testing.T) {
	s, _, in, counter := fixture(t, "unknown")
	if _, e := s.Execute(t.Context(), in); e == nil {
		t.Fatal("missing unknown error")
	}
	if _, e := s.Reconcile(t.Context(), in); e == nil {
		t.Fatal("unknown invented completion")
	}
	if _, e := s.Manage(t.Context(), operation(in, "reset", "reset", map[string]any{}), in.Workspace); !errors.Is(e, p.ErrConflict) {
		t.Fatal("unknown task permitted reset", e)
	}
	if _, e := s.Execute(t.Context(), in); e == nil || countCalls(counter) != 1 {
		t.Fatal("unknown replayed inference")
	}
	next := in
	next.Task.ID = "next"
	next.Task.Attempt = "next-attempt"
	if _, e := s.Execute(t.Context(), next); !errors.Is(e, p.ErrConflict) {
		t.Fatal("unknown session admitted another input", e)
	}
}
func TestFullOriginTargetPathAndAttemptIsolation(t *testing.T) {
	s, _, in, counter := fixture(t, "complete")
	if _, e := s.Execute(t.Context(), in); e != nil {
		t.Fatal(e)
	}
	changes := []func(*port.Invocation){func(v *port.Invocation) { v.Task.Request.Origin.Frontend = "other" }, func(v *port.Invocation) { v.Task.Request.Origin.App = "other" }, func(v *port.Invocation) { v.Task.Request.Origin.Tenant = "other" }, func(v *port.Invocation) { v.Task.Request.Origin.Chat = "other" }, func(v *port.Invocation) { v.Task.Request.Origin.Thread = "other" }, func(v *port.Invocation) { v.Task.Request.Origin.Actor = "other" }, func(v *port.Invocation) { v.Task.Request.Target.Node = "other" }, func(v *port.Invocation) { v.Task.Request.Session = "other" }, func(v *port.Invocation) { v.Task.Attempt = "other" }, func(v *port.Invocation) {
		v.Workspace = filepath.Dir(v.Workspace)
		v.Task.Request.WorkspacePath = v.Workspace
	}}
	for i, change := range changes {
		other := in
		change(&other)
		if _, e := s.Reconcile(t.Context(), other); e == nil {
			t.Fatalf("scope change %d read original proof", i)
		}
	}
	if countCalls(counter) != 1 {
		t.Fatal("scope check repeated model")
	}
}
func TestModelChangesApplyNextTurnAndResetMutationIsIdempotent(t *testing.T) {
	s, _, in, counter := fixture(t, "complete")
	first, e := s.Execute(t.Context(), in)
	if e != nil {
		t.Fatal(e)
	}
	op := operation(in, "next-model", "model", map[string]string{"model": "second-model", "effort": "high"})
	a, e := s.Manage(t.Context(), op, in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	b, e := s.Manage(t.Context(), op, in.Workspace)
	if e != nil || string(a.Data) != string(b.Data) {
		t.Fatal("model mutation not stable", e)
	}
	next := in
	next.Task.ID = "next"
	next.Task.Attempt = "attempt-2"
	next.Task.Order = 2
	out, e := s.Execute(t.Context(), next)
	if e != nil || out.Result.Model != "second-model" || out.Result.NativeSession != first.Result.NativeSession {
		t.Fatal("model change lost native context", e)
	}
	reset := operation(in, "stable-reset", "reset", map[string]any{})
	a, e = s.Manage(t.Context(), reset, in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	b, e = s.Manage(t.Context(), reset, in.Workspace)
	if e != nil || string(a.Data) != string(b.Data) {
		t.Fatal("reset changed after lost response", e)
	}
	reset.Origin.Thread = "other"
	if _, e = s.Manage(t.Context(), reset, in.Workspace); !errors.Is(e, p.ErrConflict) {
		t.Fatal("mutation ID crossed origin", e)
	}
	if countCalls(counter) != 2 {
		t.Fatal("management invoked model")
	}
}

type waitingTool struct {
	entered, stopped chan struct{}
	calls            atomic.Int32
}

func (w *waitingTool) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "synthetic_tool", Description: "Wait.", Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (w *waitingTool) Bind(port.Invocation) []port.Tool { return []port.Tool{w} }
func (w *waitingTool) Call(ctx context.Context, _ port.ToolCall) (json.RawMessage, error) {
	w.calls.Add(1)
	close(w.entered)
	<-ctx.Done()
	close(w.stopped)
	return nil, ctx.Err()
}
func TestSlowHostToolDoesNotBlockScopedStopAndCannotOutliveTask(t *testing.T) {
	s, _, in, counter := fixture(t, "tool")
	tool := &waitingTool{entered: make(chan struct{}), stopped: make(chan struct{})}
	s.tools = []port.ToolSource{tool}
	done := make(chan p.Outcome, 1)
	errs := make(chan error, 1)
	go func() { out, e := s.Execute(t.Context(), in); done <- out; errs <- e }()
	select {
	case <-tool.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("host tool not entered")
	}
	other := in
	other.Task.Request.Origin.Thread = "other"
	if e := s.Control(t.Context(), other, p.Control{ID: "wrong-stop", Kind: "cancel"}); e == nil {
		t.Fatal("cross-thread stop accepted")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if e := s.Control(ctx, in, p.Control{ID: "stop", Kind: "cancel"}); e != nil {
		t.Fatal("control blocked behind tool", e)
	}
	select {
	case out := <-done:
		if out.State != p.Cancelled {
			t.Fatal("native cancellation lost", out.State)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stop stuck")
	}
	if e := <-errs; e != nil {
		t.Fatal(e)
	}
	select {
	case <-tool.stopped:
	default:
		t.Fatal("host tool outlived native outcome")
	}
	if tool.calls.Load() != 1 || countCalls(counter) != 1 {
		t.Fatal("stop replayed work")
	}
}
func TestPersistenceFailureCannotLeaveSuccessfulMutationInMemory(t *testing.T) {
	s, _, in, _ := fixture(t, "complete")
	registry := filepath.Join(s.config.StateDir, "registry.json")
	if e := os.Mkdir(registry, 0700); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Manage(t.Context(), operation(in, "model", "model", map[string]string{"model": "second-model"}), in.Workspace); e == nil {
		t.Fatal("failed persistence reported success")
	}
	if len(s.journal.Sessions) != 0 || len(s.journal.Mutations) != 0 {
		t.Fatal("failed persistence changed permissions/configuration")
	}
}
func TestPreparingProofAndTamperedNativeEvidence(t *testing.T) {
	t.Run("not-submitted", func(t *testing.T) {
		s, _, in, counter := fixture(t, "complete")
		s.config.NodeBinary = "/missing/hb-claude-test-node"
		if _, e := s.Execute(t.Context(), in); e == nil {
			t.Fatal("missing start failure")
		}
		out, e := s.Reconcile(t.Context(), in)
		if e != nil || out.State != p.Failed || out.Result.ErrorCode != "claude_preparation_interrupted_no_input" || countCalls(counter) != 0 {
			t.Fatal("preparation could not prove no input", e)
		}
	})
	t.Run("evidence-scope", func(t *testing.T) {
		s, _, in, _ := fixture(t, "lost")
		_, _ = s.Execute(t.Context(), in)
		r := s.journal.Receipts[in.Task.ID]
		v, e := s.readEvidence(r, in.Workspace)
		if e != nil {
			t.Fatal(e)
		}
		v.Workspace = filepath.Dir(in.Workspace)
		b, _ := json.Marshal(v)
		if e := privatefile.Write(s.evidencePath(r), b); e != nil {
			t.Fatal(e)
		}
		if _, e = s.Reconcile(t.Context(), in); e == nil {
			t.Fatal("tampered proof released claims")
		}
	})
}
func TestUnsupportedControlsAndImagesAreExplicit(t *testing.T) {
	s, _, in, counter := fixture(t, "complete")
	if e := s.Control(t.Context(), in, p.Control{ID: "steer", Kind: "steer"}); !errors.Is(e, p.ErrUnsupported) {
		t.Fatal(e)
	}
	in.Task.Request.Input = json.RawMessage(`{"text":"hello","images":["untrusted-path"]}`)
	out, e := s.Execute(t.Context(), in)
	if e != nil || out.State != p.Failed || countCalls(counter) != 0 {
		t.Fatal("unsupported input reached native", e)
	}
}
func TestProviderStateHasSingleOwner(t *testing.T) {
	_, c, _, _ := fixture(t, "complete")
	raw, _ := json.Marshal(c)
	if _, e := New(raw); !errors.Is(e, p.ErrConflict) {
		t.Fatal("second provider acquired live state", e)
	}
}

type countingTool struct {
	calls       int
	failReceipt func()
}

func (c *countingTool) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "test", Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (c *countingTool) Call(context.Context, port.ToolCall) (json.RawMessage, error) {
	c.calls++
	if c.failReceipt != nil {
		c.failReceipt()
	}
	return json.RawMessage(`{"done":true}`), nil
}
func TestHostToolReceiptSurvivesLostResponseAndUnknownWriteNeverRepeats(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			s, c, in, _ := fixture(t, "complete")
			r, _, _, e := s.reserve(in)
			if e != nil {
				t.Fatal(e)
			}
			tool := &countingTool{}
			registry := filepath.Join(c.StateDir, "registry.json")
			saved := registry + ".saved"
			if fail {
				tool.failReceipt = func() {
					if e := os.Rename(registry, saved); e != nil {
						t.Fatal(e)
					}
					if e := os.Mkdir(registry, 0700); e != nil {
						t.Fatal(e)
					}
				}
			}
			f := frame{ID: "original-native-call", Name: "test", Arguments: json.RawMessage(`{}`)}
			_, code := s.callTool(t.Context(), r, f, tool)
			if fail && code != "tool_requires_reconciliation" {
				t.Fatal("lost tool evidence was treated as no side effect")
			}
			if fail {
				if e := os.Remove(registry); e != nil {
					t.Fatal(e)
				}
				if e := os.Rename(saved, registry); e != nil {
					t.Fatal(e)
				}
			}
			if e := s.Close(); e != nil {
				t.Fatal(e)
			}
			raw, _ := json.Marshal(c)
			provider, e := New(raw)
			if e != nil {
				t.Fatal(e)
			}
			fresh := provider.(*Provider)
			defer fresh.Close()
			_, code = fresh.callTool(t.Context(), r, f, tool)
			if tool.calls != 1 || fail && code != "tool_requires_reconciliation" || !fail && code != "" {
				t.Fatal("fresh caller repeated original tool side effect")
			}
			f.Arguments = json.RawMessage(`{"other":true}`)
			if _, code = fresh.callTool(t.Context(), r, f, tool); code != "tool_conflict" || tool.calls != 1 {
				t.Fatal("native call ID changed arguments")
			}
		})
	}
}

func TestRuntimeProfilesAreExplicitAndStateCannotChangeRuntime(t *testing.T) {
	s, c, in, _ := fixture(t, "complete")
	if _, e := s.Execute(t.Context(), in); e != nil {
		t.Fatal(e)
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	c.Runtime = "node"
	raw, _ := json.Marshal(c)
	if _, e := New(raw); !errors.Is(e, p.ErrConflict) {
		t.Fatal("native state was silently reused by another runtime", e)
	}
	c.StateDir = filepath.Join(t.TempDir(), "node-profile")
	raw, _ = json.Marshal(c)
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	node := v.(*Provider)
	defer node.Close()
	out, e := node.Execute(t.Context(), in)
	if e != nil || out.State != p.Succeeded {
		t.Fatal("explicit Node profile failed", e)
	}
	c.Runtime = "unverified"
	raw, _ = json.Marshal(c)
	if _, e = New(raw); !errors.Is(e, p.ErrUnsupported) {
		t.Fatal("unverified runtime accepted", e)
	}
}

func TestNewManagerCannotTreatLivePreparationAsInterrupted(t *testing.T) {
	s, _, in, counter := fixture(t, "complete")
	leave, e := s.claimTask(in.Task.ID)
	if e != nil {
		t.Fatal(e)
	}
	_, _, _, e = s.reserve(in)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Reconcile(t.Context(), in); !errors.Is(e, p.ErrConflict) {
		t.Fatal("fresh manager declared a live preparing call terminal", e)
	}
	if _, e = s.Execute(t.Context(), in); !errors.Is(e, p.ErrConflict) {
		t.Fatal("second caller entered live task", e)
	}
	if e = s.Close(); !errors.Is(e, p.ErrConflict) {
		t.Fatal("live reservation lost exclusive state ownership", e)
	}
	if s.journal.Receipts[in.Task.ID].Outcome != nil || countCalls(counter) != 0 {
		t.Fatal("recovery fabricated a result or dispatched input")
	}
	leave()
	out, e := s.Reconcile(t.Context(), in)
	if e != nil || out.State != p.Failed || out.Result.ErrorCode != "claude_preparation_interrupted_no_input" {
		t.Fatal("ended preparation could not be recovered", e)
	}
}

func TestEnvironmentDefaultChangesOnRestartWithoutLosingNativeSession(t *testing.T) {
	s, c, in, _ := fixture(t, "complete")
	a, e := s.Execute(t.Context(), in)
	if e != nil {
		t.Fatal(e)
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	c.Model.Model = "second-model"
	raw, _ := json.Marshal(c)
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	fresh := v.(*Provider)
	defer fresh.Close()
	next := in
	next.Task.ID = "next-default"
	next.Task.Attempt = "next-attempt"
	next.Task.Order = 2
	b, e := fresh.Execute(t.Context(), next)
	if e != nil || b.Result.Model != "second-model" || b.Result.NativeSession != a.Result.NativeSession {
		t.Fatal("new environment default was frozen into old session", e)
	}
}

func TestMalformedWorkerFrameFailsPromptlyAndDoesNotReplay(t *testing.T) {
	s, _, in, counter := fixture(t, "invalid-frame")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := s.Execute(ctx, in)
	if p.ExecutionCode(err) != "provider_protocol_error" {
		t.Fatal("invalid frame silently waited for timeout", err)
	}
	if countCalls(counter) != 1 {
		t.Fatal("protocol error replayed native work")
	}
}

func TestNativeActivityHasIndependentContentFreeCallback(t *testing.T) {
	s, _, in, counter := fixture(t, "activity")
	touches, observed := 0, 0
	in.Activity = func() error { touches++; return nil }
	in.Observe = func(result p.Result) error {
		observed++
		if result.Progress != "" {
			t.Fatal("activity became model text")
		}
		return nil
	}
	out, err := s.Execute(t.Context(), in)
	if err != nil || out.State != p.Succeeded || touches != 10 || observed != 1 || countCalls(counter) != 1 {
		t.Fatal("activity missing or journal flooded", touches, observed, err)
	}
}
func TestActivityFailureDoesNotReplayTheNativeTurn(t *testing.T) {
	s, _, in, counter := fixture(t, "activity")
	in.Activity = func() error { return p.ErrUnavailable }
	if _, err := s.Execute(t.Context(), in); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("activity persistence error hidden", err)
	}
	_, _ = s.Reconcile(t.Context(), in)
	if countCalls(counter) != 1 {
		t.Fatal("activity recovery replayed native invocation")
	}
}
