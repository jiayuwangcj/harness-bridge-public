package codex

import (
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"os"
	"strings"
	"testing"
)

func seedHistory(t *testing.T, store, workspace string) {
	t.Helper()
	thread := nativeThread{ID: "external-history", CWD: workspace, Name: "构建问题调查", Preview: "先检查构建配置", UpdatedAt: 1700000000, Source: json.RawMessage(`"cli"`), Turns: []nativeTurn{{ID: "old-turn", Status: "completed", Items: []nativeItem{{Type: "userMessage", Text: "Source background"}, {Type: "agentMessage", Text: "Source conclusion"}}}}}
	thread.Status.Type = "idle"
	raw, _ := json.Marshal(fakeState{Threads: map[string]nativeThread{thread.ID: thread}})
	if e := os.WriteFile(store, raw, 0600); e != nil {
		t.Fatal(e)
	}
}
func discover(t *testing.T, s *Provider, in port.Invocation) p.SessionCandidates {
	t.Helper()
	r, e := s.Manage(t.Context(), op(in, "session_candidates", map[string]string{}), in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	var c p.SessionCandidates
	if json.Unmarshal(r.Data, &c) != nil {
		t.Fatal("bad candidates")
	}
	return c
}
func TestSessionDiscoveryIsExplicitMetadataOnlyAndScoped(t *testing.T) {
	s, in, _, store := fixture(t)
	seedHistory(t, store, in.Workspace)
	if list := discover(t, s, in); len(list.Items) != 0 || list.External {
		t.Fatal("external history enabled without operator grant")
	}
	s.config.ExternalSessionOrigins = []p.Origin{in.Task.Request.Origin}
	list := discover(t, s, in)
	if len(list.Items) != 1 || list.Items[0].Title != "构建问题调查" || list.Items[0].Choice == "external-history" {
		t.Fatal("missing human-readable opaque offer")
	}
	if state := readFake(t, store); state.Starts != 0 || len(state.Threads) != 1 {
		t.Fatal("discovery created a session or called model")
	}
	choice := list.Items[0].Choice
	other := in
	other.Task.Request.Origin.Chat = "other-window"
	if _, e := s.Manage(t.Context(), op(other, "session_select", map[string]string{"choice": choice}), in.Workspace); e == nil {
		t.Fatal("choice crossed window")
	}
	if _, e := s.Manage(t.Context(), op(in, "session_select", map[string]string{"choice": "external-history"}), in.Workspace); e == nil {
		t.Fatal("raw ID bypassed offer")
	}
}
func TestExternalSessionSelectionIsLazyIdempotentAndRetainsCurrentTools(t *testing.T) {
	s, in, _, store := fixture(t)
	seedHistory(t, store, in.Workspace)
	s.config.ExternalSessionOrigins = []p.Origin{in.Task.Request.Origin}
	candidates := discover(t, s, in)
	selection := op(in, "session_select", map[string]string{"choice": candidates.Items[0].Choice})
	for range 2 {
		if _, e := s.Manage(t.Context(), selection, in.Workspace); e != nil {
			t.Fatal(e)
		}
	}
	if len(s.journal.Sessions) != 1 || len(readFake(t, store).Threads) != 1 {
		t.Fatal("selection created native sessions")
	}
	calls := 0
	s.tools = []port.ToolSource{toolSource{&calls}}
	out, e := s.Execute(t.Context(), input(in, "tool"))
	if e != nil || out.State != p.Succeeded || calls != 1 {
		t.Fatal("inherited context lost current tools", e)
	}
	state := readFake(t, store)
	if state.Starts != 1 || state.Injections != 1 || len(state.Threads) != 2 || len(state.Threads["external-history"].Turns) != 1 {
		t.Fatal("source modified or history rerun")
	}
	joined := string(mustJSON(state.Settings))
	if !strings.Contains(joined, "Source conclusion") || !strings.Contains(joined, "synthetic_tool") {
		t.Fatal("missing imported history or fresh tool definitions")
	}
	if _, e = s.Execute(t.Context(), input(in, "tool")); e != nil || readFake(t, store).Injections != 1 || calls != 1 {
		t.Fatal("replayed history or model", e)
	}
}
func TestUnconfirmedHistoryInjectionNeverRepeatsOrStartsANewTurn(t *testing.T) {
	s, in, _, store := fixture(t)
	t.Setenv("HB_CODEX_TEST_LOST_INJECT", "1")
	seedHistory(t, store, in.Workspace)
	s.config.ExternalSessionOrigins = []p.Origin{in.Task.Request.Origin}
	list := discover(t, s, in)
	if _, e := s.Manage(t.Context(), op(in, "session_select", map[string]string{"choice": list.Items[0].Choice}), in.Workspace); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Execute(t.Context(), in); e == nil {
		t.Fatal("lost injection falsely confirmed")
	}
	if _, e := s.Execute(t.Context(), in); e == nil {
		t.Fatal("unconfirmed injection resumed")
	}
	state := readFake(t, store)
	if state.Injections != 1 || state.Starts != 0 {
		t.Fatal("replayed injection or engineering input")
	}
}
func TestExternalHistoryNeverReplaysAnUnfinishedSourceTurn(t *testing.T) {
	s, in, _, store := fixture(t)
	seedHistory(t, store, in.Workspace)
	state := readFake(t, store)
	thread := state.Threads["external-history"]
	thread.Turns[0].Status = "inProgress"
	state.Threads[thread.ID] = thread
	raw, _ := json.Marshal(state)
	_ = os.WriteFile(store, raw, 0600)
	s.config.ExternalSessionOrigins = []p.Origin{in.Task.Request.Origin}
	list := discover(t, s, in)
	if _, e := s.Manage(t.Context(), op(in, "session_select", map[string]string{"choice": list.Items[0].Choice}), in.Workspace); e != nil {
		t.Fatal(e)
	}
	out, e := s.Execute(t.Context(), in)
	if e != nil || out.State != p.Failed {
		t.Fatal("unfinished source accepted", e)
	}
	if state = readFake(t, store); state.Starts != 0 || len(state.Threads) != 1 {
		t.Fatal("created thread before checking source history")
	}
}
func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func TestOversizedHistoryCanResetWithoutReplayingItsFailedTask(t *testing.T) {
	s, in, _, store := fixture(t)
	seedHistory(t, store, in.Workspace)
	state := readFake(t, store)
	thread := state.Threads["external-history"]
	thread.Turns[0].Items[1].Text = strings.Repeat("synthetic-history ", 2000000)
	state.Threads[thread.ID] = thread
	raw, _ := json.Marshal(state)
	_ = os.WriteFile(store, raw, 0600)
	s.config.ExternalSessionOrigins = []p.Origin{in.Task.Request.Origin}
	list := discover(t, s, in)
	_, e := s.Manage(t.Context(), op(in, "session_select", map[string]string{"choice": list.Items[0].Choice}), in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	out, e := s.Execute(t.Context(), in)
	if e != nil || out.State != p.Failed || out.Result.ErrorCode != "session_history_too_large_no_new_input" || !strings.Contains(string(out.Result.Output), "/inherit new") {
		t.Fatal("history failure was not actionable", e, out.Result.ErrorCode)
	}
	if state = readFake(t, store); state.Starts != 0 || state.Injections != 0 {
		t.Fatal("oversized history caused a native side effect")
	}
	if _, e = s.Manage(t.Context(), op(in, "reset", map[string]any{}), in.Workspace); e != nil {
		t.Fatal(e)
	}
	ss := s.boundSession(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace)
	if ss.Source != "" || ss.Thread != "" {
		t.Fatal("reset retained the failed lazy import")
	}
	in.Task.ID = "explicit-next-task"
	in.Task.Attempt = "explicit-next-attempt"
	out, e = s.Execute(t.Context(), input(in, "new user work"))
	if e != nil || out.State != p.Succeeded {
		t.Fatal("fresh task could not start after reset", e)
	}
	if state = readFake(t, store); state.Starts != 1 || state.Injections != 0 || len(state.Threads["external-history"].Turns) != 1 {
		t.Fatal("old source changed or history import retried")
	}
}
