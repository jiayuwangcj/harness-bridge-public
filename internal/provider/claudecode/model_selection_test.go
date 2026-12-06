package claudecode

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestConfiguredModelDirectoryReportsIntentAndRecoversSameOperation(t *testing.T) {
	s, c, in, counter := fixture(t, "success")
	operation := func(action string, args any) p.AgentOperation {
		raw, _ := json.Marshal(args)
		return p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: in.Task.Request.Origin, Target: in.Task.Request.Target, Workspace: in.Task.Request.Workspace, WorkspacePath: in.Workspace, Session: in.Task.Request.Session, Action: action, Arguments: raw}
	}
	dir, err := s.Manage(t.Context(), operation("models", map[string]any{}), in.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	var catalog modelcatalog.Catalog
	if json.Unmarshal(dir.Data, &catalog) != nil || catalog.Validate() != nil || catalog.Source != "operator_configured_allowlist" || catalog.Entitlement || catalog.Models[0].EffortSource != "runtime_configuration" {
		t.Fatal("configured directory misrepresented")
	}
	if _, err = s.Manage(t.Context(), operation("model", p.ModelSelection{Model: "model"}), in.Workspace); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("ambiguous family accepted", err)
	}
	change := operation("model", p.ModelSelection{Model: "SECOND_MODEL", Effort: "HIGH"})
	first, err := s.Manage(t.Context(), change, in.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Next p.ModelSelection `json:"next_model"`
	}
	_ = json.Unmarshal(first.Data, &result)
	if result.Next.Model != "second-model" || result.Next.Effort != "high" {
		t.Fatal("canonical selection lost")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(c)
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	fresh := v.(*Provider)
	defer fresh.Close()
	second, err := fresh.Manage(t.Context(), change, in.Workspace)
	if err != nil || string(second.Data) != string(first.Data) || countCalls(counter) != 0 {
		t.Fatal("fresh management agent reran inference", err)
	}
	foreign := change
	foreign.Target.Node = "other-node"
	if _, err = fresh.Manage(t.Context(), foreign, in.Workspace); !errors.Is(err, p.ErrConflict) {
		t.Fatal("foreign scope reused receipt", err)
	}
}
