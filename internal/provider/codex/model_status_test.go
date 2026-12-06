package codex

import (
	"encoding/json"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestStatusReadsCwdNativeConfigurationWithoutInferenceOrOverrides(t *testing.T) {
	for _, scenario := range []string{"config", "default", "unavailable", "explicit"} {
		t.Run(scenario, func(t *testing.T) {
			s, in, _, store := fixture(t)
			s.config.Model.Effort = ""
			if scenario == "config" {
				t.Setenv("HB_CODEX_TEST_CONFIG_EFFORT", "high")
			}
			if scenario == "unavailable" {
				t.Setenv("HB_CODEX_TEST_CONFIG_READ_FAIL", "1")
			}
			if scenario == "explicit" {
				s.config.Model.Effort = "medium"
				t.Setenv("HB_CODEX_TEST_CONFIG_EFFORT", "high")
			}
			for range 2 {
				status, err := s.Manage(t.Context(), op(in, "status", map[string]any{}), in.Workspace)
				if err != nil {
					t.Fatal(err)
				}
				var v struct {
					Next      p.ModelSelection `json:"next_model"`
					Effective p.ModelSelection `json:"effective_model"`
					Source    string           `json:"effective_model_source"`
				}
				if json.Unmarshal(status.Data, &v) != nil || strings.Contains(string(status.Data), "excluded-private-field") {
					t.Fatal("invalid/private status")
				}
				want := map[string]string{"config": "high", "default": "medium", "unavailable": "", "explicit": "medium"}[scenario]
				if v.Effective.Effort != want {
					t.Fatal("incorrect native reasoning effort", scenario, v)
				}
				if scenario != "explicit" && v.Next.Effort != "" {
					t.Fatal("read mutated explicit model override")
				}
				if scenario == "unavailable" && v.Source != "unavailable" {
					t.Fatal("invented default after read failure")
				}
			}
			state := readFake(t, store)
			if state.Starts != 0 || state.Injections != 0 || len(state.Threads) != 0 {
				t.Fatal("status resumed/created/invoked a native thread")
			}
			for _, raw := range state.Settings {
				var fields map[string]any
				_ = json.Unmarshal(raw, &fields)
				if fields["includeLayers"] != false || fields["cwd"] != in.Workspace {
					t.Fatal("configuration read escaped cwd or exposed layers")
				}
			}
		})
	}
}

func TestNativeEffortSurvivesExecutionRestartAndIndependentNextTurnChange(t *testing.T) {
	s, in, raw, store := fixture(t)
	s.config.Model.Effort = ""
	t.Setenv("HB_CODEX_TEST_NATIVE_EFFORT", "high")
	t.Setenv("HB_CODEX_TEST_CONFIG_EFFORT", "medium")
	out, err := s.Execute(t.Context(), in)
	if err != nil || out.State != p.Succeeded || out.Result.Effort != "high" {
		t.Fatal("native thread effort discarded", err)
	}
	var turnEffort string
	for _, data := range readFake(t, store).Settings {
		var fields map[string]any
		_ = json.Unmarshal(data, &fields)
		if fields["clientUserMessageId"] != nil {
			turnEffort, _ = fields["effort"].(string)
		}
	}
	if turnEffort != "high" {
		t.Fatal("display and native turn parameters differ")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	value, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	fresh := value.(*Provider)
	defer fresh.Close()
	status, err := fresh.Manage(t.Context(), op(in, "status", map[string]any{}), in.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Model  p.ModelSelection `json:"effective_model"`
		Source string           `json:"effective_model_source"`
	}
	_ = json.Unmarshal(status.Data, &v)
	if v.Model.Effort != "high" || v.Source != "native_session" {
		t.Fatal("restart lost native settings", v)
	}
	foreign := in
	foreign.Task.Request.Origin.Actor = "another-user"
	other, err := fresh.Manage(t.Context(), op(foreign, "status", map[string]any{}), in.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal(other.Data, &v)
	if v.Model.Effort != "medium" || v.Source == "native_session" {
		t.Fatal("status reused another origin's native effort")
	}
	_, err = fresh.Manage(t.Context(), op(in, "model", p.ModelSelection{Model: "synthetic-model", Effort: "medium"}), in.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := fresh.Reconcile(t.Context(), in)
	if err != nil || recovered.Result.Effort != "high" || readFake(t, store).Starts != 1 {
		t.Fatal("new setting rewrote/replayed original result", err)
	}
	// A second turn can resume the same native session, preserving the current
	// explicit override even when the resume response reports another default.
	next := in
	next.Task.ID = "second-task"
	next.Task.Attempt = "second-attempt"
	next.Task.Order = 2
	next.Task.Request.RequestID = "second-message"
	continued, err := fresh.Execute(t.Context(), next)
	if err != nil || continued.Result.Effort != "medium" {
		t.Fatal("resume overwrote explicit effort", err)
	}
}
