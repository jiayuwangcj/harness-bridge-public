package codex

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestToolsRefreshRetainsCompleteOriginalHistoryAndDoesNotReplay(t *testing.T) {
	s, in, _, store := fixture(t)
	first, err := s.Execute(t.Context(), in)
	if err != nil || first.State != p.Succeeded {
		t.Fatal(err)
	}
	old := readFake(t, store)
	original := p.Fingerprint(old.Threads[first.Result.NativeSession])
	calls := 0
	s.tools = []port.ToolSource{toolSource{&calls}}
	next := input(in, "tool")
	next.Task.ID = "task-2"
	next.Task.Attempt = "attempt-2"
	next.Task.Request.RequestID = "message-2"
	next.Task.Order++
	out, err := s.Execute(t.Context(), next)
	if err != nil || out.State != p.Succeeded {
		t.Fatal("tool refresh failed", err, out.Result.ErrorCode)
	}
	state := readFake(t, store)
	if len(state.Threads) != 2 || state.Injections != 1 || state.Starts != 2 || calls != 1 || out.Result.NativeSession == first.Result.NativeSession {
		t.Fatal("history lost or calls replayed")
	}
	if p.Fingerprint(state.Threads[first.Result.NativeSession]) != original {
		t.Fatal("source thread modified")
	}
	for _, settings := range state.Settings {
		var value struct {
			Items []struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"items"`
		}
		_ = json.Unmarshal(settings, &value)
		if len(value.Items) > 0 && len(value.Items[0].Content) > 0 {
			if !strings.Contains(value.Items[0].Content[0].Text, "synthetic final") {
				t.Fatal("raw prior answer not retained")
			}
		}
	}
	if _, err = s.Execute(t.Context(), next); err != nil || readFake(t, store).Starts != 2 || calls != 1 {
		t.Fatal("duplicate input replay", err)
	}
	third := input(next, "normal")
	third.Task.ID = "task-3"
	third.Task.Attempt = "attempt-3"
	third.Task.Order++
	if out, err = s.Execute(t.Context(), third); err != nil || out.State != p.Succeeded || readFake(t, store).Injections != 1 {
		t.Fatal("refresh repeated", err)
	}
}

func TestToolsRefreshLostImportRecoverableWithoutOldAgentOrInference(t *testing.T) {
	s, in, raw, store := fixture(t)
	if _, err := s.Execute(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	t.Setenv("HB_CODEX_TEST_LOST_INJECT", "1")
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	s = v.(*Provider)
	calls := 0
	s.tools = []port.ToolSource{toolSource{&calls}}
	in.Task.ID = "task-2"
	in.Task.Attempt = "attempt-2"
	in.Task.Order++
	if _, err := s.Execute(t.Context(), in); err == nil {
		t.Fatal("lost import should be uncertain")
	}
	_ = s.Close()
	v, err = New(raw)
	if err != nil {
		t.Fatal(err)
	}
	fresh := v.(*Provider)
	defer fresh.Close()
	out, err := fresh.Reconcile(t.Context(), in)
	if err != nil || out.State != p.Failed || out.Result.ErrorCode != "codex_preparation_interrupted_no_new_input" {
		t.Fatal("fresh recovery failed", err)
	}
	state := readFake(t, store)
	if state.Starts != 1 || state.Injections != 1 || calls != 0 {
		t.Fatal("recovery replayed inference/import")
	}
	if _, err = os.Stat(store); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HB_CODEX_TEST_LOST_INJECT", "")
	fresh.tools = []port.ToolSource{toolSource{&calls}}
	in.Task.ID = "new-input-after-recovery"
	in.Task.Attempt = "new-attempt"
	in.Task.Order++
	out, err = fresh.Execute(t.Context(), in)
	if err != nil || out.State != p.Succeeded || readFake(t, store).Starts != 2 || calls != 0 {
		t.Fatal("new input requires memory-dropping reset or replays original", err)
	}
}
