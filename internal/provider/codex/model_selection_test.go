package codex

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestModelSelectionResolvesDirectoryAndRecoversWithoutLiveCatalog(t *testing.T) {
	file := filepath.Join(t.TempDir(), "catalog.json")
	entries := []modelInfo{
		{Model: "gpt-8.1-sun", Name: "GPT 8.1 Sun", Efforts: []modelcatalog.Effort{{Effort: "medium"}, {Effort: "high"}}},
		{Model: "gpt-8.2-sun", Name: "GPT 8.2 Sun", Efforts: []modelcatalog.Effort{{Effort: "high"}}},
	}
	raw, _ := json.Marshal(entries)
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HB_CODEX_TEST_CATALOG_FILE", file)
	s, in, config, store := fixture(t)
	for _, selection := range []p.ModelSelection{{Model: "sun", Effort: "high"}, {Model: "8.2 sun", Effort: "max"}, {Model: "gpt-8.9-sun"}} {
		if _, err := s.Manage(t.Context(), op(in, "model", selection), in.Workspace); !errors.Is(err, p.ErrInvalid) {
			t.Fatal("invalid choice was accepted", err)
		}
	}
	change := op(in, "model", p.ModelSelection{Model: "8.2 sun", Effort: "HIGH"})
	first, err := s.Manage(t.Context(), change, in.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Next p.ModelSelection `json:"next_model"`
	}
	if json.Unmarshal(first.Data, &result) != nil || result.Next.Model != "gpt-8.2-sun" || result.Next.Effort != "high" {
		t.Fatal("noncanonical setting persisted")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, []byte("unavailable"), 0600); err != nil {
		t.Fatal(err)
	}
	v, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	fresh := v.(*Provider)
	defer fresh.Close()
	recovered, err := fresh.Manage(t.Context(), change, in.Workspace)
	if err != nil || string(recovered.Data) != string(first.Data) {
		t.Fatal("recovery re-resolved original alias", err)
	}
	foreign := change
	foreign.Origin.Actor = "foreign-actor"
	if _, err = fresh.Manage(t.Context(), foreign, in.Workspace); !errors.Is(err, p.ErrConflict) {
		t.Fatal("operation ID reused across origins", err)
	}
	if _, err = fresh.Manage(t.Context(), op(in, "model", p.ModelSelection{Model: "gpt-8.1-sun"}), in.Workspace); err == nil {
		t.Fatal("directory failure ignored")
	}
	if state := readFake(t, store); state.Starts != 0 || state.Injections != 0 || len(state.Threads) != 0 {
		t.Fatal("model management invoked inference")
	}
}
func TestExactModelOfferCannotResolveToAnotherModelAfterRemoval(t *testing.T) {
	file := filepath.Join(t.TempDir(), "catalog.json")
	raw, _ := json.Marshal([]modelInfo{{Model: "replacement-model", Name: "gpt-8.1-sun"}})
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HB_CODEX_TEST_CATALOG_FILE", file)
	s, in, _, _ := fixture(t)
	if _, err := s.Manage(t.Context(), op(in, "model", map[string]any{"model": "gpt-8.1-sun", "exact": true}), in.Workspace); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("expired canonical offer selected a replacement", err)
	}
}

func TestModelPersistenceFailureDoesNotLeaveAnUnsavedSelectionOrReceipt(t *testing.T) {
	s, in, _, _ := fixture(t)
	file := filepath.Join(s.config.StateDir, "registry.json")
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(file, 0600)
	change := op(in, "model", p.ModelSelection{Model: "synthetic-model", Effort: "high"})
	if _, err := s.Manage(t.Context(), change, in.Workspace); err == nil {
		t.Fatal("failed persistence reported success")
	}
	s.mu.Lock()
	ss := s.boundSession(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace)
	effort := ss.Model.Effort
	_, saved := s.journal.Mutations[change.ID]
	s.mu.Unlock()
	if effort != "medium" || saved {
		t.Fatal("failed save left a new model or successful receipt")
	}
}
