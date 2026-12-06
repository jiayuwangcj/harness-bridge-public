package claudecode

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestManualCompactReusesSessionAndRecoversLostResultWithoutRerunningTools(t *testing.T) {
	s, c, in, counter := fixture(t, "normal")
	first, err := s.Execute(t.Context(), in)
	if err != nil || first.State != p.Succeeded {
		t.Fatal(err)
	}
	original := s.journal.Receipts[in.Task.ID]
	in.Task.ID, in.Task.Attempt, in.Task.Order = "compact-task", "compact-attempt", 2
	in.Task.Request.RequestID = "compact-message"
	in.Task.Request.Input = json.RawMessage(`{"text":"/compact","operation":"compact"}`)
	in.Context = "This engineering context must never wrap a native command."
	raw, _ := json.Marshal(map[string]string{"mode": "lost", "counter": counter})
	if err = os.WriteFile(c.Worker, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Execute(t.Context(), in); !errors.Is(err, p.ErrUnavailable) || countCalls(counter) != 2 {
		t.Fatal("expected independently persisted native result with lost IPC", err)
	}
	_ = s.Close()
	raw, _ = json.Marshal(c)
	provider, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	next := provider.(*Provider)
	defer next.Close()
	result, err := next.Reconcile(t.Context(), in)
	if err != nil || result.State != p.Succeeded || result.Result.NativeSession != first.Result.NativeSession || countCalls(counter) != 2 {
		t.Fatal("fresh agent replayed compact or lost the old session", err)
	}
	if p.Fingerprint(next.journal.Receipts[original.Task]) != p.Fingerprint(original) {
		t.Fatal("compaction rewrote the original engineering receipt")
	}
	foreign := in
	foreign.Task.Request.Origin.Actor = "another-user"
	if _, err = next.Reconcile(t.Context(), foreign); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("another origin read the compaction receipt", err)
	}
}

func TestManualCompactDoesNotCreateAnEmptyReplacementSession(t *testing.T) {
	s, _, in, counter := fixture(t, "normal")
	in.Task.Request.Input = json.RawMessage(`{"text":"/compact","operation":"compact"}`)
	out, err := s.Execute(t.Context(), in)
	if err != nil || out.State != p.Failed || out.Result.ErrorCode != "claude_compact_session_missing_no_input" || countCalls(counter) != 0 || len(s.journal.Sessions) != 0 {
		t.Fatal("missing history triggered a new native session", err)
	}
}
