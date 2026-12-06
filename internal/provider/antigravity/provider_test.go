package antigravity

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func fakeBinary(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	logPath := filepath.Join(root, "args.log")
	path := filepath.Join(root, "agy")
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then echo 1.5.19; exit 0; fi
if [ "$1" = "models" ]; then printf 'test-model\tTest Model\nsecond-model-low\tSecond Model (Low)\nsecond-model-high\tSecond Model (High)\n'; exit 0; fi
printf '%%s\n' "$@" >> %q
conv=conv-1
prev=
for a in "$@"; do
  if [ "$prev" = "--conversation" ]; then conv="$a"; fi
  prev="$a"
done
printf '{"event":"init","conversation_id":"%%s","init":{"model":"test-model"}}\n' "$conv"
printf '{"event":"step_update","step_update":{"conversation_id":"%%s","state":"ACTIVE","step_type":"agent_response","text_delta":"working"}}\n' "$conv"
printf '{"event":"result","result":{"conversation_id":"%%s","status":"SUCCESS","response":"OK","usage":{"input_tokens":10,"output_tokens":2,"cache_read_tokens":3,"total_tokens":12}}}\n' "$conv"
`, logPath)
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return path, logPath
}

func testProvider(t *testing.T) (*Provider, string, string, p.Origin, p.Target, string) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "state")
	if err := os.Mkdir(state, 0o700); err != nil {
		t.Fatal(err)
	}
	binary, logPath := fakeBinary(t)
	c := Config{ID: "antigravity-test", Binary: binary, StateDir: state, Model: p.ModelSelection{Model: "test-model", Effort: "medium"}, TimeoutSeconds: 30}
	raw, _ := json.Marshal(c)
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	provider := v.(*Provider)
	t.Cleanup(func() { _ = provider.Close() })
	o := p.Origin{Frontend: "front", Platform: "feishu", App: "app", Tenant: "tenant", Kind: "p2p", Chat: "chat", Actor: "actor"}
	target := p.Target{Node: "worker-example", Provider: c.ID, Capability: Capability}
	return provider, root, logPath, o, target, state
}

func invocation(o p.Origin, target p.Target, root, task, session, text string) port.Invocation {
	return port.Invocation{
		Task:      p.Task{ID: task, Attempt: "attempt-" + task, Request: p.Request{Version: p.Version, RequestID: "msg-" + task, Origin: o, Target: target, Workspace: "harness-bridge", WorkspacePath: root, Session: session, Input: json.RawMessage(`{"text":` + fmt.Sprintf("%q", text) + `}`)}},
		Workspace: root,
	}
}

func TestExecutePersistsConversationAndPreventsReplay(t *testing.T) {
	provider, root, logPath, o, target, state := testProvider(t)
	var progress []string
	in := invocation(o, target, root, "task-1", "session-1", "hello")
	in.Observe = func(r p.Result) error {
		if r.Progress != "" {
			progress = append(progress, r.Progress)
		}
		return nil
	}
	out, err := provider.Execute(context.Background(), in)
	if err != nil || out.State != p.Succeeded {
		t.Fatalf("execute = %v/%v", out, err)
	}
	var text struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(out.Result.Output, &text) != nil || text.Text != "OK" || out.Result.NativeSession != "conv-1" || !strings.Contains(string(out.Result.Usage), `"total"`) || !strings.Contains(string(out.Result.Usage), `"inputTokens":10`) || len(progress) != 0 {
		t.Fatalf("unexpected outcome %+v progress %v", out, progress)
	}
	raw, err := os.ReadFile(filepath.Join(state, "state.json"))
	if err != nil || !strings.Contains(string(raw), "conv-1") {
		t.Fatalf("conversation not persisted: %v", err)
	}

	before, _ := os.ReadFile(logPath)
	if dup, err := provider.Execute(context.Background(), in); err != nil || dup.State != p.Succeeded || dup.Result.NativeSession != "conv-1" {
		t.Fatalf("duplicate = %v/%v", dup, err)
	}
	after, _ := os.ReadFile(logPath)
	if string(before) != string(after) {
		t.Fatal("duplicate attempt re-ran the native CLI")
	}

	next := invocation(o, target, root, "task-2", "session-1", "again")
	if out, err := provider.Execute(context.Background(), next); err != nil || out.State != p.Succeeded {
		args, _ := os.ReadFile(logPath)
		t.Fatalf("resume = %v/%v args=%q", out, err, args)
	}
	args, _ := os.ReadFile(logPath)
	if !strings.Contains(string(args), "--conversation\nconv-1") {
		t.Fatalf("resume did not pass the conversation: %s", args)
	}
}

func TestExecuteRejectsAttachmentsWithoutNativeCall(t *testing.T) {
	provider, root, logPath, o, target, _ := testProvider(t)
	in := invocation(o, target, root, "task-attach", "session-1", "see file")
	in.Task.Request.Input = json.RawMessage(`{"text":"see file","files":["hb-asset:test"]}`)
	out, err := provider.Execute(context.Background(), in)
	if err != nil || out.State != p.Failed || out.Result.ErrorCode != "antigravity_attachments_unsupported" {
		t.Fatalf("attachments = %v/%v", out, err)
	}
	if _, err := os.Stat(logPath); !os.IsNotExist(err) {
		t.Fatal("attachment rejection started the CLI")
	}
}

func TestManageStatusModelsModelReset(t *testing.T) {
	provider, root, _, o, target, _ := testProvider(t)
	op := func(action string, args string) p.AgentOperation {
		return p.AgentOperation{Version: p.AgentVersion, ID: "op-" + action, Origin: o, Target: target, Workspace: "harness-bridge", WorkspacePath: root, Session: "session-1", Action: action, Arguments: json.RawMessage(args)}
	}
	status, err := provider.Manage(context.Background(), op("status", `{}`), root)
	if err != nil || !strings.Contains(string(status.Data), `"phase":"idle"`) || !strings.Contains(string(status.Data), `"model":"test-model"`) {
		t.Fatalf("status = %s/%v", status.Data, err)
	}
	catalogRaw, err := provider.Manage(context.Background(), op("models", `{}`), root)
	if err != nil {
		t.Fatal(err)
	}
	var catalog modelcatalog.Catalog
	if json.Unmarshal(catalogRaw.Data, &catalog) != nil || len(catalog.Models) != 3 {
		t.Fatalf("catalog = %s/%v", catalogRaw.Data, err)
	}
	if len(catalog.Models[0].Efforts) != 0 || len(catalog.Models[1].Efforts) != 1 || catalog.Models[1].DefaultEffort != "low" {
		t.Fatalf("catalog advertised unsupported effort: %+v", catalog.Models)
	}
	selected, err := provider.Manage(context.Background(), op("model", `{"model":"second-model-low","effort":"low"}`), root)
	if err != nil || !strings.Contains(string(selected.Data), `"model":"second-model-low"`) || !strings.Contains(string(selected.Data), `"effort":"low"`) {
		t.Fatalf("model = %s/%v", selected.Data, err)
	}
	bad := op("model", `{"model":"second-model-low","effort":"turbo"}`)
	bad.ID += "-invalid"
	if _, err := provider.Manage(t.Context(), bad, root); err != p.ErrInvalid {
		t.Fatalf("unknown effort = %v", err)
	}
	status, err = provider.Manage(t.Context(), op("status", `{}`), root)
	if err != nil || !strings.Contains(string(status.Data), `"next_model":{"model":"second-model-low","effort":"low"}`) {
		t.Fatalf("invalid selection changed next model: %s/%v", status.Data, err)
	}
	if _, err := provider.Manage(context.Background(), op("reset", `{}`), root); err != nil {
		t.Fatal(err)
	}
	status, err = provider.Manage(context.Background(), op("status", `{}`), root)
	if err != nil || !strings.Contains(string(status.Data), `"native_session":""`) {
		t.Fatalf("reset status = %s/%v", status.Data, err)
	}
}

func TestModelSwitchUsesNearestAndReplaysSavedReceipt(t *testing.T) {
	s, work, logPath, origin, target, _ := testProvider(t)
	op := p.AgentOperation{Version: p.AgentVersion, ID: "closest-model", Origin: origin, Target: target, Workspace: "project", Session: "session", Action: "model", Arguments: json.RawMessage(`{"model":"second-model-low","effort":"xhigh","exact":true}`)}
	first, err := s.Manage(t.Context(), op, work)
	if err != nil || !strings.Contains(string(first.Data), `"next_model":{"model":"second-model-high","effort":"high"}`) || !strings.Contains(string(first.Data), `"adjusted_from":{"model":"second-model-low","effort":"xhigh"}`) {
		t.Fatalf("switch = %s/%v", first.Data, err)
	}
	if _, err := os.Stat(logPath); !os.IsNotExist(err) {
		t.Fatal("switch ran an engineering turn")
	}
	later := op
	later.ID = "another-change"
	later.Arguments = json.RawMessage(`{"model":"second-model-low","effort":"low"}`)
	in := invocation(origin, target, work, "first-turn-after-switch", op.Session, "fixture prompt")
	in.Observe = func(p.Result) error {
		_, err := s.Manage(t.Context(), later, work)
		return err
	}
	if outcome, err := s.Execute(t.Context(), in); err != nil || outcome.State != p.Succeeded {
		t.Fatalf("turn = %+v/%v", outcome, err)
	}
	args, err := os.ReadFile(logPath)
	if err != nil || !strings.Contains(string(args), "--model\nsecond-model-high\n--effort\nhigh\n") {
		t.Fatalf("turn did not use nearest variant: %s/%v", args, err)
	}
	config := s.config
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(config)
	opened, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	s = opened.(*Provider)
	defer s.Close()
	s.config.Binary = filepath.Join(work, "unavailable-catalog")
	again, err := s.Manage(t.Context(), op, work)
	if err != nil || string(again.Data) != string(first.Data) || s.modelFor(s.sessionKey(origin, work, op.Session, "")).Model != "second-model-low" {
		t.Fatalf("retry changed the setting or read the catalog: %s/%v", again.Data, err)
	}
}

func TestInvalidModelSelectionReportsSafeRecovery(t *testing.T) {
	s, work, _, origin, target, _ := testProvider(t)
	script := `#!/bin/sh
printf '%s\n' '{"event":"result","result":{"status":"ERROR","response":"","error":"invalid model selection (--model ...): conflicts with --effort=xhigh [private native details]"}}'
exit 1
`
	if err := os.WriteFile(s.config.Binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	in := invocation(origin, target, work, "bad-model", "session-1", "synthetic request")
	out, err := s.Execute(t.Context(), in)
	if err != nil || out.State != p.Failed || out.Result.ErrorCode != "antigravity_model_effort_conflict" || out.Result.OutputSource != "system" {
		t.Fatalf("execute = %+v/%v", out, err)
	}
	if body := string(out.Result.Output); !strings.Contains(body, "思考强度冲突") || !strings.Contains(body, "/models") || strings.Contains(body, "private native details") {
		t.Fatalf("unexpected diagnostic output: %s", body)
	}
}

func TestStreamingDeltasNeverBecomeIndividualMessages(t *testing.T) {
	s, work, _, origin, target, _ := testProvider(t)
	final := "first\n\n第二行\n```text\nliteral \\n\n```"
	events := []any{map[string]any{"event": "init", "conversation_id": "conv-1", "init": map[string]string{"model": "test-model", "cwd": work}}}
	for _, delta := range []string{"f", "i", "r", "s", "t", "\n", "\n", "第", "二", "行"} {
		events = append(events, map[string]any{"event": "step_update", "step_update": map[string]string{"conversation_id": "conv-1", "step_type": "agent_response", "text_delta": delta}})
	}
	events = append(events, map[string]any{"event": "result", "result": map[string]string{"conversation_id": "conv-1", "status": "SUCCESS", "response": final}})
	script := "#!/bin/sh\ncat <<'HB_SYNTHETIC_EVENTS'\n"
	for _, event := range events {
		b, _ := json.Marshal(event)
		script += string(b) + "\n"
	}
	script += "HB_SYNTHETIC_EVENTS\n"
	if err := os.WriteFile(s.config.Binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	in := invocation(origin, target, work, "stream-task", "stream-session", "synthetic")
	observed, activities := 0, 0
	in.Observe = func(result p.Result) error {
		observed++
		if result.Progress != "" {
			t.Fatal("token delta leaked to chat")
		}
		return nil
	}
	in.Activity = func() error { activities++; return nil }
	out, err := s.Execute(t.Context(), in)
	if err != nil || out.State != p.Succeeded {
		t.Fatal("execute failed", err)
	}
	var output struct{ Text string }
	_ = json.Unmarshal(out.Result.Output, &output)
	if output.Text != final || observed != 1 || activities != len(events) {
		t.Fatal("final text, framing or activity incorrect", observed, activities)
	}
	changed := in
	changed.Task.Request.Input = json.RawMessage(`{"text":"modified"}`)
	if _, err := s.Execute(t.Context(), changed); err != p.ErrConflict {
		t.Fatal("changed request reused old result", err)
	}
}

func TestModelsCatalogCachedAfterFirstAttempt(t *testing.T) {
	s, work, _, origin, target, _ := testProvider(t)
	op := func(id, action, args string) p.AgentOperation {
		return p.AgentOperation{Version: p.AgentVersion, ID: id, Origin: origin, Target: target, Workspace: "harness-bridge", WorkspacePath: work, Session: "session-cache", Action: action, Arguments: json.RawMessage(args)}
	}
	first, err := s.Manage(t.Context(), op("models-1", "models", `{}`), work)
	if err != nil || !strings.Contains(string(first.Data), `"second-model-high"`) {
		t.Fatalf("first models = %s/%v", first.Data, err)
	}
	// Swap binary to an invalid one; subsequent model switch uses cached catalog.
	saved := s.config.Binary
	s.config.Binary = filepath.Join(work, "missing-agy")
	selected, err := s.Manage(t.Context(), op("model-1", "model", `{"model":"second-model-high","effort":"high","exact":true}`), work)
	if err != nil || !strings.Contains(string(selected.Data), `"second-model-high"`) {
		t.Fatalf("cached model switch = %s/%v", selected.Data, err)
	}
	// Explicit models call attempts live refresh.
	if _, err := s.Manage(t.Context(), op("models-2", "models", `{}`), work); err != p.ErrUnavailable {
		t.Fatalf("expected live refresh error when binary missing, got %v", err)
	}
	s.config.Binary = saved
}

func TestQuotaExhaustionIsReportedExplicitly(t *testing.T) {
	result := &struct {
		ConversationID string `json:"conversation_id"`
		Status         string `json:"status"`
		Response       string `json:"response"`
		Error          string `json:"error"`
		Usage          *usage `json:"usage"`
	}{
		ConversationID: "conv-quota",
		Status:         "ERROR",
		Error:          "RESOURCE_EXHAUSTED (code 429): Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 159h47m43s.",
	}
	state := &streamState{result: &streamEvent{Result: result}}
	out := state.outcome(conversation{ID: "conv-quota"})
	if out.State != p.Failed || out.Result.ErrorCode != "antigravity_quota_exhausted" {
		t.Fatalf("quota outcome = %+v", out)
	}
	var text struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(out.Result.Output, &text) != nil || !strings.Contains(text.Text, "159h47m43s") || !strings.Contains(text.Text, "免费额度") {
		t.Fatalf("quota text = %s", out.Result.Output)
	}
}

func TestQuotaObservationAppearsInStatusAndUsage(t *testing.T) {
	s, work, _, origin, target, _ := testProvider(t)
	s.observeQuota(p.Outcome{State: p.Failed, Result: p.Result{ErrorCode: "antigravity_quota_exhausted"}}, "RESOURCE_EXHAUSTED (code 429): Individual quota reached. Resets in 159h47m43s.")
	op := func(action string) p.AgentOperation {
		return p.AgentOperation{Version: p.AgentVersion, ID: "quota-" + action, Origin: origin, Target: target, Workspace: "harness-bridge", WorkspacePath: work, Session: "session-1", Action: action, Arguments: json.RawMessage(`{}`)}
	}
	status, err := s.Manage(t.Context(), op("status"), work)
	if err != nil || !strings.Contains(string(status.Data), `"state":"exhausted"`) || !strings.Contains(string(status.Data), `"phase":"quota_exhausted"`) || !strings.Contains(string(status.Data), `"reset_at"`) {
		t.Fatalf("status quota = %s/%v", status.Data, err)
	}
	usage, err := s.Manage(t.Context(), op("usage"), work)
	if err != nil || !strings.Contains(string(usage.Data), `"quota"`) || !strings.Contains(string(usage.Data), `"exhausted"`) {
		t.Fatalf("usage quota = %s/%v", usage.Data, err)
	}
}
