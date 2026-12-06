package contextio

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestExportProofSurvivesWorkerUnavailabilityAndRejectsWrongFingerprint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "proof.json")
	snapshot := p.ContextSnapshot{Version: p.ContextVersion, Workspace: "fake-workspace", Path: "/fake", Format: "fake", Records: []json.RawMessage{json.RawMessage(`{"text":"unfinished raw original"}`)}}
	raw, _ := json.Marshal(map[string]any{"version": p.ContextVersion, "fingerprint": "scope-proof", "snapshot": snapshot})
	if e := privatefile.Write(path, raw); e != nil {
		t.Fatal(e)
	}
	// No native agent, worker executable, key or model exists on this caller.
	got, e := Read(t.Context(), "/does-not-exist", "/no-worker", nil, nil, path, "scope-proof")
	if e != nil || p.Fingerprint(got) != p.Fingerprint(snapshot) {
		t.Fatal("saved export was not reused", e)
	}
	if _, e = Read(t.Context(), "/does-not-exist", "/no-worker", nil, nil, path, "foreign"); !errors.Is(e, p.ErrConflict) {
		t.Fatal("foreign proof accepted", e)
	}
}
