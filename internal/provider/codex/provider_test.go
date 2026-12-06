package codex

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "--version" {
		version := os.Getenv("HB_CODEX_TEST_VERSION")
		if version == "" {
			version = NativeVersion
		}
		fmt.Println("codex-cli " + version)
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "app-server" {
		fakeServer()
		return
	}
	os.Exit(m.Run())
}

type fakeState struct {
	Injections  int                     `json:"injections"`
	Threads     map[string]nativeThread `json:"threads"`
	Starts      int                     `json:"starts"`
	ToolResults int                     `json:"tool_results"`
	Settings    []json.RawMessage       `json:"settings,omitempty"`
	Steers      int                     `json:"steers"`
}

func fakeServer() {
	path := os.Getenv("HB_CODEX_TEST_STORE")
	state := fakeState{Threads: map[string]nativeThread{}}
	if raw, e := os.ReadFile(path); e == nil {
		_ = json.Unmarshal(raw, &state)
	}
	write := func(v any) { _ = json.NewEncoder(os.Stdout).Encode(v) }
	save := func() {
		raw, err := json.Marshal(state)
		if err != nil {
			panic(err)
		}
		if err := privatefile.Write(path, raw); err != nil {
			panic(err)
		}
	}
	complete := func(threadID string, status string, text string) {
		t := state.Threads[threadID]
		i := len(t.Turns) - 1
		turn := t.Turns[i]
		turn.Status = status
		turn.Items = append(turn.Items, nativeItem{Type: "agentMessage", Phase: "final_answer", Text: text})
		t.Turns[i] = turn
		t.Status.Type = "idle"
		state.Threads[threadID] = t
		save()
		write(map[string]any{"method": "item/completed", "params": map[string]any{"threadId": threadID, "item": nativeItem{Type: "agentMessage", Phase: "final_answer", Text: text}}})
		write(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": threadID, "turn": turn}})
	}
	scan := bufio.NewScanner(os.Stdin)
	scan.Buffer(make([]byte, 4096), 8<<20)
	var toolThread string
	for scan.Scan() {
		var msg rpcMessage
		if json.Unmarshal(scan.Bytes(), &msg) != nil {
			continue
		}
		if msg.Method == "" {
			var id string
			_ = json.Unmarshal(msg.ID, &id)
			if id == "host-call" {
				state.ToolResults++
				save()
				complete(toolThread, "completed", "tool completed")
			}
			continue
		}
		if fail := os.Getenv("HB_CODEX_TEST_PROBE_FAIL"); fail != "" && fail == msg.Method {
			write(map[string]any{"id": msg.ID, "error": map[string]any{"code": -32601}})
			continue
		}
		var a map[string]json.RawMessage
		_ = json.Unmarshal(msg.Params, &a)
		get := func(k string) string { var v string; _ = json.Unmarshal(a[k], &v); return v }
		result := any(map[string]any{})
		switch msg.Method {
		case "initialize":
			save()
			result = map[string]string{"userAgent": "synthetic"}
		case "initialized":
			continue
		case "model/list":
			result = map[string]any{"data": []any{map[string]any{"model": "synthetic-model", "displayName": "Synthetic", "isDefault": true, "defaultReasoningEffort": "medium", "supportedReasoningEfforts": []any{map[string]string{"reasoningEffort": "medium"}, map[string]string{"reasoningEffort": "high"}}}}, "nextCursor": nil}
			if path := os.Getenv("HB_CODEX_TEST_CATALOG_FILE"); path != "" {
				raw, err := os.ReadFile(path)
				var entries []modelInfo
				if err != nil || json.Unmarshal(raw, &entries) != nil {
					write(map[string]any{"id": msg.ID, "error": map[string]any{"code": -32000}})
					continue
				}
				result = map[string]any{"data": entries, "nextCursor": nil}
			}
		case "config/read":
			state.Settings = append(state.Settings, append(json.RawMessage(nil), msg.Params...))
			save()
			if os.Getenv("HB_CODEX_TEST_CONFIG_READ_FAIL") == "1" {
				write(map[string]any{"id": msg.ID, "error": map[string]any{"code": -32000}})
				continue
			}
			result = map[string]any{"config": map[string]string{"model": "synthetic-model", "model_reasoning_effort": os.Getenv("HB_CODEX_TEST_CONFIG_EFFORT"), "unrelated_secret": "excluded-private-field"}}
		case "account/rateLimits/read":
			result = map[string]any{"rateLimits": map[string]any{"primary": map[string]any{"usedPercent": 0, "resetsAt": 2000000000}}}
		case "thread/start":
			id := fmt.Sprintf("native-%d", len(state.Threads)+1)
			t := nativeThread{ID: id, CWD: get("cwd"), Model: "synthetic-model"}
			t.Status.Type = "idle"
			state.Threads[id] = t
			save()
			state.Settings = append(state.Settings, append(json.RawMessage(nil), msg.Params...))
			save()
			result = map[string]any{"thread": t, "cwd": t.CWD, "model": "synthetic-model", "reasoningEffort": os.Getenv("HB_CODEX_TEST_NATIVE_EFFORT"), "approvalPolicy": "never", "sandbox": map[string]string{"type": "dangerFullAccess"}}
		case "thread/list":
			var list []nativeThread
			for _, v := range state.Threads {
				if v.CWD == get("cwd") {
					list = append(list, v)
				}
			}
			sort.Slice(list, func(i, j int) bool { return list[i].UpdatedAt > list[j].UpdatedAt })
			result = map[string]any{"data": list, "nextCursor": nil}
		case "thread/turns/list":
			result = map[string]any{"data": state.Threads[get("threadId")].Turns, "nextCursor": nil}
		case "thread/inject_items":
			state.Injections++
			state.Settings = append(state.Settings, append(json.RawMessage(nil), msg.Params...))
			save()
			if os.Getenv("HB_CODEX_TEST_LOST_INJECT") == "1" {
				return
			}
		case "thread/read":
			thread := state.Threads[get("threadId")]
			var include bool
			_ = json.Unmarshal(a["includeTurns"], &include)
			if !include {
				thread.Turns = nil
			}
			result = map[string]any{"thread": thread}
		case "thread/resume":
			t := state.Threads[get("threadId")]
			state.Settings = append(state.Settings, append(json.RawMessage(nil), msg.Params...))
			save()
			result = map[string]any{"thread": t, "cwd": t.CWD, "model": "synthetic-model", "reasoningEffort": os.Getenv("HB_CODEX_TEST_NATIVE_EFFORT"), "approvalPolicy": "never", "sandbox": map[string]string{"type": "dangerFullAccess"}}
		case "turn/start":
			state.Settings = append(state.Settings, append(json.RawMessage(nil), msg.Params...))
			id := get("threadId")
			t := state.Threads[id]
			state.Starts++
			turn := nativeTurn{ID: fmt.Sprintf("turn-%d", state.Starts), Status: "inProgress", Items: []nativeItem{{Type: "userMessage", ClientID: get("clientUserMessageId")}}}
			t.Turns = append(t.Turns, turn)
			t.Status.Type = "active"
			state.Threads[id] = t
			save()
			var input []struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal(a["input"], &input)
			text := input[0].Text
			if text != "lost-start" {
				write(map[string]any{"id": msg.ID, "result": map[string]any{"turn": turn}})
			}
			write(map[string]any{"method": "item/completed", "params": map[string]any{"threadId": id, "item": nativeItem{Type: "agentMessage", Phase: "commentary", Text: "synthetic progress"}}})
			switch text {
			case "block":
				continue
			case "lost-start":
				complete(id, "completed", "recovered without rerun")
				return
			case "lost-turn":
				return
			case "quota":
				turn.Status = "failed"
				turn.Error = &struct {
					Info json.RawMessage `json:"codexErrorInfo"`
				}{json.RawMessage(`"usageLimitExceeded"`)}
				t.Turns[len(t.Turns)-1] = turn
				t.Status.Type = "idle"
				state.Threads[id] = t
				save()
				write(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": id, "turn": turn}})
				continue
			case "tool":
				toolThread = id
				write(map[string]any{"id": "host-call", "method": "item/tool/call", "params": map[string]any{"threadId": id, "turnId": turn.ID, "callId": "native-tool-call", "tool": "synthetic_tool", "arguments": map[string]string{"query": "test"}}})
				continue
			default:
				complete(id, "completed", "synthetic final")
				continue
			}
		case "turn/interrupt":
			write(map[string]any{"id": msg.ID, "result": result})
			complete(get("threadId"), "interrupted", "interrupted")
			continue
		case "turn/steer":
			state.Steers++
			save()
		default:
			write(map[string]any{"id": msg.ID, "error": map[string]any{"code": -32601}})
			continue
		}
		write(map[string]any{"id": msg.ID, "result": result})
	}
}
func TestUpdatedCodexVersionAcceptedWhenAppServerBasicsWork(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HB_CODEX_TEST_STORE", filepath.Join(root, "fake-native.json"))
	t.Setenv("HB_CODEX_TEST_VERSION", "9.9.9")
	c := Config{ID: "codex-test", Binary: os.Args[0], StateDir: filepath.Join(root, "private"), TimeoutSeconds: 20, Model: p.ModelSelection{Model: "synthetic-model", Effort: "medium"}}
	raw, _ := json.Marshal(c)
	v, e := New(raw)
	if e != nil {
		t.Fatalf("updated CLI rejected: %v", e)
	}
	_ = v.(*Provider).Close()
}

func TestMissingAppServerBasicMethodRejected(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HB_CODEX_TEST_STORE", filepath.Join(root, "fake-native.json"))
	t.Setenv("HB_CODEX_TEST_PROBE_FAIL", "model/list")
	c := Config{ID: "codex-test", Binary: os.Args[0], StateDir: filepath.Join(root, "private"), TimeoutSeconds: 20, Model: p.ModelSelection{Model: "synthetic-model", Effort: "medium"}}
	raw, _ := json.Marshal(c)
	if _, e := New(raw); !errors.Is(e, p.ErrUnsupported) {
		t.Fatalf("missing app-server method error = %v, want ErrUnsupported", e)
	}
}

func fixture(t *testing.T) (*Provider, port.Invocation, []byte, string) {
	t.Helper()
	root := t.TempDir()
	store := filepath.Join(root, "fake-native.json")
	t.Setenv("HB_CODEX_TEST_STORE", store)
	c := Config{ID: "codex-test", Binary: os.Args[0], StateDir: filepath.Join(root, "private"), TimeoutSeconds: 20, Model: p.ModelSelection{Model: "synthetic-model", Effort: "medium"}}
	raw, _ := json.Marshal(c)
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	provider := v.(*Provider)
	t.Cleanup(func() { provider.Close() })
	o := p.Origin{Frontend: "front", Platform: "synthetic", App: "app", Tenant: "tenant", Kind: "p2p", Chat: "chat", Actor: "actor"}
	in := port.Invocation{Workspace: root, Task: p.Task{ID: "task-1", Attempt: "attempt-1", Order: 1, Request: p.Request{WorkspacePath: root, Version: p.Version, RequestID: "message-1", Origin: o, Session: "logical-session", Workspace: "workspace", Target: p.Target{Node: "node", Provider: c.ID, Capability: Capability}, Input: json.RawMessage(`{"text":"normal"}`)}}}
	return provider, in, raw, store
}
func input(in port.Invocation, text string) port.Invocation {
	in.Task.Request.Input, _ = json.Marshal(map[string]string{"text": text})
	return in
}
func readFake(t *testing.T, path string) fakeState {
	t.Helper()
	raw, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	var state fakeState
	if json.Unmarshal(raw, &state) != nil {
		t.Fatal("invalid fake store")
	}
	return state
}
func op(in port.Invocation, action string, args any) p.AgentOperation {
	raw, _ := json.Marshal(args)
	return p.AgentOperation{Version: p.AgentVersion, ID: p.Key(action, p.ID()), Origin: in.Task.Request.Origin, Target: in.Task.Request.Target, Workspace: in.Task.Request.Workspace, Session: in.Task.Request.Session, Action: action, Arguments: raw}
}
func TestNativeExecutionPersistenceModelAndOwnedSessions(t *testing.T) {
	s, in, raw, store := fixture(t)
	ctx := context.Background()
	var progress []p.Result
	var activity int
	in.Activity = func() error { activity++; return nil }
	in.Observe = func(r p.Result) error { progress = append(progress, r); return nil }
	out, e := s.Execute(ctx, in)
	if e != nil || out.State != p.Succeeded || !strings.Contains(string(out.Result.Output), "synthetic final") || strings.Contains(string(out.Result.Output), "progress") {
		t.Fatal("wrong native result", e, out.State)
	}
	if len(progress) < 2 || progress[0].Model != "synthetic-model" || activity == 0 {
		t.Fatal("missing native metadata, progress or activity")
	}
	if _, e = s.Execute(ctx, in); e != nil || readFake(t, store).Starts != 1 {
		t.Fatal("duplicate execution", e)
	}
	if _, e = s.Manage(ctx, op(in, "model", p.ModelSelection{Model: "synthetic-model", Effort: "invalid"}), in.Workspace); e == nil {
		t.Fatal("invalid model setting accepted")
	}
	if _, e = s.Manage(ctx, op(in, "model", p.ModelSelection{Model: "synthetic-model", Effort: "high"}), in.Workspace); e != nil {
		t.Fatal(e)
	}
	list, e := s.Manage(ctx, op(in, "sessions", map[string]any{}), in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	var entries struct {
		Sessions []session `json:"sessions"`
	}
	json.Unmarshal(list.Data, &entries)
	if len(entries.Sessions) != 1 {
		t.Fatal("missing owned native session")
	}
	other := in
	other.Task.Request.Origin.Actor = "other"
	if _, e = s.Manage(ctx, op(other, "bind", map[string]string{"session": entries.Sessions[0].Thread}), in.Workspace); e == nil {
		t.Fatal("cross-identity bind")
	}
	if _, e = s.Manage(ctx, op(in, "reset", map[string]any{}), in.Workspace); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Manage(ctx, op(in, "bind", map[string]string{"session": entries.Sessions[0].Thread}), in.Workspace); e != nil {
		t.Fatal(e)
	}
	s.Close()
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	defer v.(*Provider).Close()
	if _, e = v.Execute(ctx, in); e != nil || readFake(t, store).Starts != 1 {
		t.Fatal("restart replayed model", e)
	}
}
func TestNativeLostStartReplyReconcilesCompletedTurnWithoutResubmission(t *testing.T) {
	s, in, raw, store := fixture(t)
	in = input(in, "lost-start")
	if _, e := s.Execute(context.Background(), in); e == nil {
		t.Fatal("lost response reported completion")
	}
	s.Close()
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	defer v.(*Provider).Close()
	out, e := v.Execute(context.Background(), in)
	if e != nil || out.State != p.Succeeded || readFake(t, store).Starts != 1 {
		t.Fatal("readback recovery failed", e)
	}
}
func TestNativeUnfinishedTurnStaysUnknownAndIsNotReplayed(t *testing.T) {
	s, in, raw, store := fixture(t)
	in = input(in, "lost-turn")
	if _, e := s.Execute(context.Background(), in); e == nil {
		t.Fatal("expected uncertain result")
	}
	s.Close()
	v, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	defer v.(*Provider).Close()
	if _, e = v.Execute(context.Background(), in); e == nil || readFake(t, store).Starts != 1 {
		t.Fatal("unfinished native turn replayed", e)
	}
}

func TestNativeDeadlineReportsTimeout(t *testing.T) {
	s, in, _, store := fixture(t)
	in = input(in, "block")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err := s.Execute(ctx, in)
	if p.ExecutionCode(err) != "provider_timeout" {
		t.Fatalf("native timeout diagnostic lost: %v", err)
	}
	if starts := readFake(t, store).Starts; starts != 1 {
		t.Fatalf("native turn starts = %d, want 1", starts)
	}
}
func TestNativeStopSteerAndNextTurnModelAreIndependent(t *testing.T) {
	s, in, _, store := fixture(t)
	in = input(in, "block")
	ctx := context.Background()
	started := make(chan struct{})
	var once sync.Once
	in.Observe = func(r p.Result) error {
		if r.NativeRun != "" {
			once.Do(func() { close(started) })
		}
		return nil
	}
	done := make(chan p.Outcome, 1)
	go func() { out, _ := s.Execute(ctx, in); done <- out }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("no native start")
	}
	if _, e := s.Manage(ctx, op(in, "model", p.ModelSelection{Model: "synthetic-model", Effort: "high"}), in.Workspace); e != nil {
		t.Fatal("model update blocked", e)
	}
	if _, e := s.Manage(ctx, op(in, "reset", map[string]any{}), in.Workspace); e == nil {
		t.Fatal("reset running session")
	}
	if e := s.Control(ctx, in, p.Control{Kind: "steer", Payload: json.RawMessage(`{"text":"new direction"}`)}); e != nil {
		t.Fatal(e)
	}
	if e := s.Control(ctx, in, p.Control{Kind: "cancel"}); e != nil {
		t.Fatal(e)
	}
	select {
	case out := <-done:
		if out.State != p.Cancelled {
			t.Fatal("not cancelled")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stop blocked")
	}
	if readFake(t, store).Steers != 1 {
		t.Fatal("steer not submitted")
	}
}
func TestNativeQuotaPauseOnlyContinuesAfterExplicitResume(t *testing.T) {
	s, in, _, store := fixture(t)
	in = input(in, "quota")
	paused := make(chan struct{})
	var once sync.Once
	in.Observe = func(r p.Result) error {
		if r.Phase == "paused" {
			once.Do(func() { close(paused) })
		}
		return nil
	}
	done := make(chan p.Outcome, 1)
	go func() { out, _ := s.Execute(context.Background(), in); done <- out }()
	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("quota not paused")
	}
	if readFake(t, store).Starts != 1 {
		t.Fatal("auto replay before resume")
	}
	if e := s.Control(context.Background(), in, p.Control{Kind: "resume"}); e != nil {
		t.Fatal(e)
	}
	select {
	case out := <-done:
		if out.State != p.Succeeded {
			t.Fatal("resume failed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("resume hung")
	}
	if readFake(t, store).Starts != 2 {
		t.Fatal("unexpected continuation count")
	}
}

type toolSource struct{ calls *int }

func (s toolSource) Bind(port.Invocation) []port.Tool { return []port.Tool{testTool{s.calls}} }

type testTool struct{ calls *int }

func (testTool) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "synthetic_tool", Description: "Synthetic", Parameters: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"}}}`)}
}
func (t testTool) Call(context.Context, port.ToolCall) (json.RawMessage, error) {
	*t.calls++
	return json.RawMessage(`{"ok":true}`), nil
}
func TestNativeHostToolCallUsesCurrentInvocationAndIsNotReplayed(t *testing.T) {
	s, in, _, store := fixture(t)
	calls := 0
	s.tools = []port.ToolSource{toolSource{&calls}}
	in = input(in, "tool")
	out, e := s.Execute(context.Background(), in)
	if e != nil || out.State != p.Succeeded || calls != 1 || readFake(t, store).ToolResults != 1 {
		t.Fatal("native host tool round trip failed", e)
	}
	if _, e = s.Execute(context.Background(), in); e != nil || calls != 1 {
		t.Fatal("tool replayed")
	}
}

func TestNativeAssetUploadIsBoundedAndScopedAndModelMutationsAreIdempotent(t *testing.T) {
	s, in, _, _ := fixture(t)
	defer s.Close()
	data := []byte("private synthetic file")
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	part := map[string]any{"digest": digest, "parts": 1, "index": 0, "data": base64.StdEncoding.EncodeToString(data), "kind": "file"}
	operation := op(in, "asset", part)
	got, e := s.Manage(t.Context(), operation, in.Workspace)
	if e != nil || !strings.Contains(string(got.Data), "hb-asset:") {
		t.Fatal("upload", e)
	}
	ref := "hb-asset:" + digest
	if _, e = s.resolveAsset(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace, ref); e != nil {
		t.Fatal(e)
	}
	other := in.Task.Request.Origin
	other.Actor = "different-actor"
	if _, e = s.resolveAsset(other, in.Task.Request.Session, in.Workspace, ref); e == nil {
		t.Fatal("cross-actor asset")
	}
	part["unexpected"] = true
	if _, e = s.Manage(t.Context(), op(in, "asset", part), in.Workspace); e == nil {
		t.Fatal("unknown upload field accepted")
	}
	first := op(in, "reset", map[string]any{})
	a, e := s.Manage(t.Context(), first, in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	b, e := s.Manage(t.Context(), first, in.Workspace)
	if e != nil || string(a.Data) != string(b.Data) {
		t.Fatal("reset repeated")
	}
	first.Action = "model"
	first.Arguments = json.RawMessage(`{"model":"synthetic-model"}`)
	if _, e = s.Manage(t.Context(), first, in.Workspace); e == nil {
		t.Fatal("mutation ID reused")
	}
}

func TestCodexRequiresExplicitPathAndAppliesYoloAtThreadResumeAndEveryTurn(t *testing.T) {
	s, in, _, store := fixture(t)
	defer s.Close()
	bad := in
	bad.Task.Request.WorkspacePath = ""
	out, e := s.Execute(t.Context(), bad)
	if e != nil || out.State != p.Failed {
		t.Fatal("unbound execution accepted")
	}
	if raw, readErr := os.ReadFile(store); readErr == nil {
		var state fakeState
		if json.Unmarshal(raw, &state) != nil || len(state.Threads) != 0 || state.Starts != 0 {
			t.Fatal("unbound task created native work")
		}
	} else if !os.IsNotExist(readErr) {
		t.Fatal(readErr)
	}
	for i := range 2 {
		current := in
		current.Task.ID = fmt.Sprintf("bound-%d", i)
		current.Task.Request.RequestID = fmt.Sprintf("bound-message-%d", i)
		out, e = s.Execute(t.Context(), current)
		if e != nil || out.State != p.Succeeded {
			t.Fatal("bound execution", e, out.State)
		}
	}
	state := readFake(t, store)
	if state.Starts != 2 || len(state.Threads) != 1 || len(state.Settings) != 4 {
		t.Fatal("wrong session lifecycle")
	}
	for _, raw := range state.Settings {
		var fields map[string]json.RawMessage
		json.Unmarshal(raw, &fields)
		var cwd, approval, sandbox string
		json.Unmarshal(fields["cwd"], &cwd)
		json.Unmarshal(fields["approvalPolicy"], &approval)
		if cwd != in.Workspace || approval != "never" {
			t.Fatal("cwd or approvals lost")
		}
		if v := fields["sandbox"]; len(v) > 0 {
			json.Unmarshal(v, &sandbox)
			if sandbox != "danger-full-access" {
				t.Fatal("native thread lost yolo")
			}
		} else {
			var policy struct {
				Type string `json:"type"`
			}
			json.Unmarshal(fields["sandboxPolicy"], &policy)
			if policy.Type != "dangerFullAccess" {
				t.Fatal("native turn lost yolo")
			}
		}
	}
}
