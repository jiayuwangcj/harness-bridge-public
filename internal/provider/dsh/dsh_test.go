package dsh

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && strings.HasPrefix(filepath.Base(os.Args[1]), "worker-") {
		scanner := bufio.NewScanner(os.Stdin)
		write := func(v any) { _ = json.NewEncoder(os.Stdout).Encode(v) }
		if !scanner.Scan() {
			os.Exit(1)
		}
		var run map[string]any
		_ = json.Unmarshal(scanner.Bytes(), &run)
		switch filepath.Base(os.Args[1]) {
		case "worker-plugin-crash":
			path := filepath.Join(run["root"].(string), "probe-count")
			file, e := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
			if e != nil {
				os.Exit(9)
			}
			file.WriteString("x")
			file.Close()
			os.Exit(3)
		case "worker-plugins":
			if run["method"] != "plugins" || run["key_file"] != nil || run["model"] != nil || run["text"] != nil || run["tools"] != nil {
				os.Exit(8)
			}
			write(map[string]any{"version": Version, "type": "plugins", "data": map[string]any{"root": run["root"], "id": run["id"], "fingerprint": run["fingerprint"]}})
		case "worker-large":
			write(map[string]any{"version": Version, "type": "result", "result": map[string]any{"state": "completed", "text": strings.Repeat("x", 64<<10)}})
		case "worker-reconcile":
			statePath := filepath.Join(run["sessions_root"].(string), "synthetic-proof.json")
			if run["method"] == "run" {
				_ = os.MkdirAll(filepath.Dir(statePath), 0700)
				_ = os.WriteFile(statePath, []byte(`{"state":"completed","text":"saved-result"}`), 0600)
				os.Exit(3)
			}
			if run["key_file"] != nil || run["model"] != nil || run["tools"] != nil || run["text"] != nil {
				os.Exit(4)
			}
			raw, err := os.ReadFile(statePath)
			if err != nil {
				os.Exit(5)
			}
			var result any
			_ = json.Unmarshal(raw, &result)
			write(map[string]any{"version": Version, "type": "result", "result": result})
		case "worker-invalid-frame":
			os.Stdout.WriteString("private invalid worker frame\n")
			for scanner.Scan() {
			}
		case "worker-crash":
			os.Exit(3)
		case "worker-wait":
			for scanner.Scan() {
				var control map[string]any
				_ = json.Unmarshal(scanner.Bytes(), &control)
				write(map[string]any{"version": Version, "type": "control", "id": control["id"], "ok": true})
				if control["kind"] == "cancel" {
					write(map[string]any{"version": Version, "type": "result", "result": map[string]any{"state": "cancelled", "text": "native stopped"}})
					os.Exit(0)
				}
			}
		case "worker-tool":
			write(map[string]any{"version": Version, "type": "tool_call", "id": "call-synthetic", "name": "synthetic_read", "arguments": map[string]string{"query": "hello"}})
			for scanner.Scan() {
				var control map[string]any
				_ = json.Unmarshal(scanner.Bytes(), &control)
				if control["method"] == "control" {
					write(map[string]any{"version": Version, "type": "control", "id": control["id"], "ok": true})
					if control["kind"] == "cancel" {
						write(map[string]any{"version": Version, "type": "tool_cancel", "id": "call-synthetic"})
					}
				} else if control["method"] == "tool_result" {
					write(map[string]any{"version": Version, "type": "result", "result": map[string]any{"state": "cancelled", "text": "tool settled"}})
					os.Exit(0)
				}
			}
		default:
			write(map[string]any{"version": Version, "type": "model", "model": map[string]string{"provider": "deepseek-official", "model": "deepseek-flash"}})
			write(map[string]any{"version": Version, "type": "result", "result": map[string]any{"state": "completed", "text": run["session"], "actualModel": map[string]any{"provider": "deepseek-official", "model": "deepseek-flash"}, "usage": map[string]int{"inputTokens": 7, "outputTokens": 3}}})
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

type waitingTool struct {
	entered chan struct{}
	stopped chan struct{}
}

func (t *waitingTool) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "synthetic_read", Description: "Read.", Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (t *waitingTool) Call(ctx context.Context, c port.ToolCall) (json.RawMessage, error) {
	close(t.entered)
	<-ctx.Done()
	close(t.stopped)
	return nil, ctx.Err()
}
func (t *waitingTool) Bind(port.Invocation) []port.Tool { return []port.Tool{t} }
func TestHostToolCannotBlockControlAndIsCancelledBeforeReturn(t *testing.T) {
	d := provider(t, "worker-tool")
	tool := &waitingTool{make(chan struct{}), make(chan struct{})}
	d.tools = []port.ToolSource{tool}
	in := invocation()
	done := make(chan error, 1)
	go func() {
		out, e := d.Execute(context.Background(), in)
		if e == nil && out.State != p.Cancelled {
			e = io.ErrUnexpectedEOF
		}
		done <- e
	}()
	select {
	case <-tool.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("tool not called")
	}
	if e := d.Control(context.Background(), in, p.Control{ID: "cancel-tool", Kind: "cancel"}); e != nil {
		t.Fatal(e)
	}
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("tool blocked control")
	}
	select {
	case <-tool.stopped:
	default:
		t.Fatal("tool outlived invocation")
	}
}
func provider(t *testing.T, worker string) *Provider {
	t.Helper()
	root := t.TempDir()
	key := filepath.Join(root, "key")
	if err := os.WriteFile(key, []byte("fake-test-key"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, worker), []byte("synthetic IPC helper"), 0600); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(Config{ID: "dsh-test", NodeBinary: os.Args[0], Worker: filepath.Join(root, worker), StateDir: filepath.Join(root, "native"), KeyFile: key, TimeoutSeconds: 10})
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = v.(*Provider).Close() })
	return v.(*Provider)
}
func invocation() port.Invocation {
	return port.Invocation{Workspace: "/synthetic/workspace", Task: p.Task{ID: "task-test", Attempt: "attempt-test", Request: p.Request{Session: "logical-session", Origin: p.Origin{Frontend: "front-test", Platform: "feishu", App: "app-test", Tenant: "tenant-test", Kind: "group", Chat: "chat-test", Actor: "actor-test"}, Input: json.RawMessage(`{"text":"hello"}`)}}}
}
func TestNativeProtocolOutcomeAndSessionIsolation(t *testing.T) {
	d := provider(t, "worker-success")
	in := invocation()
	observed := false
	in.Observe = func(result p.Result) error {
		observed = result.Model == "deepseek-official/deepseek-flash" && result.NativeRun == in.Task.Attempt
		return nil
	}
	a, err := d.Execute(context.Background(), in)
	if err != nil || a.State != p.Succeeded || a.Result.Model != "deepseek-official/deepseek-flash" || a.Result.NativeRun != "attempt-test" {
		t.Fatalf("bad native outcome: %v %v", a.State, err)
	}
	if !json.Valid(a.Result.Usage) {
		t.Fatal("lost real usage")
	}
	if !observed {
		t.Fatal("native model observation not reported while running")
	}
	in.Task.Request.Origin.Tenant = "tenant-other"
	in.Task.ID = "other-tenant-task"
	in.Task.Attempt = "other-tenant-attempt"
	b, err := d.Execute(context.Background(), in)
	if err != nil || a.Result.NativeSession == b.Result.NativeSession {
		t.Fatal("native identity crossed tenant")
	}
	in.Task.Request.Input = json.RawMessage(`{"text":"hello","workspace":"/untrusted"}`)
	out, err := d.Execute(context.Background(), in)
	if err != nil || out.State != p.Failed {
		t.Fatal("admitted unsupported input")
	}
}
func TestTransportFailureCannotProveTerminal(t *testing.T) {
	d := provider(t, "worker-crash")
	out, err := d.Execute(context.Background(), invocation())
	if err == nil || out.State.Terminal() {
		t.Fatal("subprocess crash fabricated completion")
	}
}
func TestControlBypassesNativeExecution(t *testing.T) {
	d := provider(t, "worker-wait")
	in := invocation()
	done := make(chan error, 1)
	go func() {
		out, err := d.Execute(context.Background(), in)
		if err == nil && out.State != p.Cancelled {
			err = io.ErrUnexpectedEOF
		}
		done <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	for {
		d.mu.Lock()
		a := d.active[in.Task.ID]
		d.mu.Unlock()
		if a != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker never admitted")
		}
		time.Sleep(time.Millisecond)
	}
	wrong := in
	wrong.Task.ID = "other-task"
	if d.Control(context.Background(), wrong, p.Control{ID: "wrong", Kind: "cancel"}) == nil {
		t.Fatal("cross-task cancel")
	}
	start := time.Now()
	if err := d.Control(context.Background(), in, p.Control{ID: "steer", Kind: "steer", Payload: json.RawMessage(`{"text":"direction"}`)}); err != nil {
		t.Fatal(err)
	}
	if err := d.Control(context.Background(), in, p.Control{ID: "stop", Kind: "cancel"}); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("controls blocked on inference")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("native completion not observed")
	}
}

func TestMalformedWorkerDoesNotWaitSilentlyForExecutionDeadline(t *testing.T) {
	d := provider(t, "worker-invalid-frame")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := d.Execute(ctx, invocation())
	if p.ExecutionCode(err) != "provider_protocol_error" {
		t.Fatal("invalid worker output ignored", err)
	}
}
