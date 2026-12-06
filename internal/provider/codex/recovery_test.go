package codex

import (
	"encoding/json"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestFreshCodexRecoveryPortReadsOriginalAttemptAfterRestart(t *testing.T) {
	for _, scenario := range []string{"lost-start", "lost-turn"} {
		t.Run(scenario, func(t *testing.T) {
			s, in, raw, store := fixture(t)
			in = input(in, scenario)
			if _, err := s.Execute(t.Context(), in); err == nil {
				t.Fatal("expected uncertain response")
			}
			_ = s.Close()
			v, err := New(raw)
			if err != nil {
				t.Fatal(err)
			}
			fresh := v.(*Provider)
			defer fresh.Close()
			for range 2 {
				out, err := fresh.Reconcile(t.Context(), in)
				if scenario == "lost-start" && (err != nil || out.State != p.Succeeded) {
					t.Fatal("fresh agent could not recover", err)
				}
				if scenario == "lost-turn" && (err == nil || out.State.Terminal()) {
					t.Fatal("unfinished execution unlocked")
				}
			}
			wrong := in
			wrong.Task.Request.Origin.Actor = "foreign"
			if _, err := fresh.Reconcile(t.Context(), wrong); err == nil {
				t.Fatal("foreign native proof leaked")
			}
			if readFake(t, store).Starts != 1 {
				t.Fatal("recovery submitted new inference")
			}
		})
	}
}
func TestFreshCodexAgentRecoversLostHistoryPreparationBeforeInput(t *testing.T) {
	s, in, _, store := fixture(t)
	t.Setenv("HB_CODEX_TEST_LOST_INJECT", "1")
	seedHistory(t, store, in.Workspace)
	s.config.ExternalSessionOrigins = []p.Origin{in.Task.Request.Origin}
	list := discover(t, s, in)
	if _, err := s.Manage(t.Context(), op(in, "session_select", map[string]string{"choice": list.Items[0].Choice}), in.Workspace); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Execute(t.Context(), in); err == nil {
		t.Fatal("expected lost preparation response")
	}
	raw, _ := json.Marshal(s.config)
	_ = s.Close()
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	fresh := v.(*Provider)
	defer fresh.Close()
	out, err := fresh.Reconcile(t.Context(), in)
	if err != nil || out.State != p.Failed || out.Result.ErrorCode != "codex_preparation_interrupted_no_new_input" {
		t.Fatal("preparation could not be reconciled", err)
	}
	if _, err := fresh.Manage(t.Context(), op(in, "session_select", map[string]string{"choice": "new"}), in.Workspace); err != nil {
		t.Fatal("new agent blocked after no-input proof", err)
	}
	state := readFake(t, store)
	if state.Starts != 0 || state.Injections != 1 {
		t.Fatal("recovery repeated model or history import")
	}
}
