package dsh

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func reopen(t *testing.T, old *Provider) *Provider {
	t.Helper()
	raw, _ := json.Marshal(old.config)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = v.(*Provider).Close() })
	return v.(*Provider)
}
func TestFreshDSHAgentRecoversLostResultAfterRestartWithoutKeyOrReplay(t *testing.T) {
	for _, instance := range []string{"first", "second"} {
		t.Run(instance, func(t *testing.T) {
			d := provider(t, "worker-reconcile")
			in := invocation()
			if _, err := d.Execute(t.Context(), in); err == nil {
				t.Fatal("expected lost response")
			}
			d = reopen(t, d)
			if err := os.Remove(d.config.KeyFile); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				out, err := d.Reconcile(t.Context(), in)
				if err != nil || out.State != p.Succeeded {
					t.Fatal("read-only recovery failed", err)
				}
			}
			wrong := in
			wrong.Task.Request.Origin.Actor = "foreign"
			if _, err := d.Reconcile(t.Context(), wrong); err == nil {
				t.Fatal("foreign receipt read")
			}
			proof := filepath.Join(d.config.StateDir, d.journal.Receipts[in.Task.ID].Session, "synthetic-proof.json")
			if _, err := os.Stat(proof); err != nil {
				t.Fatal("lost source proof")
			}
		})
	}
}
func TestDSHFreshSessionIsScopedDurableAndIdempotent(t *testing.T) {
	d := provider(t, "worker-success")
	in := invocation()
	in.Task.Request.Target = p.Target{Node: "synthetic-node", Provider: d.config.ID, Capability: Capability}
	before, err := d.Execute(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	op := p.AgentOperation{Version: p.AgentVersion, ID: "reset-once", Origin: in.Task.Request.Origin, Target: in.Task.Request.Target, Workspace: "workspace", Session: in.Task.Request.Session, Action: "session_select", Arguments: json.RawMessage(`{"choice":"new"}`)}
	if _, err := d.Manage(t.Context(), op, in.Workspace); err != nil {
		t.Fatal(err)
	}
	d = reopen(t, d)
	if _, err := d.Manage(t.Context(), op, in.Workspace); err != nil {
		t.Fatal(err)
	}
	next := in
	next.Task.ID = "next-task"
	next.Task.Attempt = "next-attempt"
	after, err := d.Execute(t.Context(), next)
	if err != nil || after.Result.NativeSession == before.Result.NativeSession {
		t.Fatal("reset reused old native session", err)
	}
	// Retrying a reset reply must not detach the new, now-used generation again.
	if _, err := d.Manage(t.Context(), op, in.Workspace); err != nil {
		t.Fatal(err)
	}
	third := next
	third.Task.ID = "third-task"
	third.Task.Attempt = "third-attempt"
	last, err := d.Execute(t.Context(), third)
	if err != nil || last.Result.NativeSession != after.Result.NativeSession {
		t.Fatal("lost reset reply created another generation")
	}
	op.Origin.Actor = "foreign"
	if _, err := d.Manage(t.Context(), op, in.Workspace); err == nil {
		t.Fatal("reset ID reused across source")
	}
}
func TestDSHUnknownCannotResetAndFailedReadDoesNotResubmit(t *testing.T) {
	d := provider(t, "worker-crash")
	in := invocation()
	in.Task.Request.Target.Provider = d.config.ID
	if _, err := d.Execute(t.Context(), in); err == nil {
		t.Fatal("expected uncertain execution")
	}
	d = reopen(t, d)
	for range 2 {
		if _, err := d.Reconcile(t.Context(), in); err == nil {
			t.Fatal("missing proof fabricated completion")
		}
	}
	op := p.AgentOperation{Version: p.AgentVersion, ID: "unsafe-reset", Origin: in.Task.Request.Origin, Target: in.Task.Request.Target, Session: in.Task.Request.Session, Action: "reset"}
	if _, err := d.Manage(context.Background(), op, in.Workspace); err != p.ErrConflict {
		t.Fatal("reset discarded unknown", err)
	}
	if len(d.journal.Receipts) != 1 || d.journal.Receipts[in.Task.ID].Outcome != nil {
		t.Fatal("failed recovery changed evidence")
	}
}
func TestDSHStateHasSingleOwnerAndCorruptionFailsClosed(t *testing.T) {
	d := provider(t, "worker-success")
	raw, _ := json.Marshal(d.config)
	if _, err := New(raw); err != p.ErrConflict {
		t.Fatal("concurrent native state owner", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d.config.StateDir, "registry.json"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(raw); err == nil {
		t.Fatal("corruption reset history")
	}
}
func TestFreshDSHAgentRecoversJournalLargerThanCredentialLimit(t *testing.T) {
	d := provider(t, "worker-large")
	in := invocation()
	for i := 0; i < 20; i++ {
		in.Task.ID, in.Task.Attempt = fmt.Sprint("task-", i), fmt.Sprint("attempt-", i)
		out, err := d.Execute(t.Context(), in)
		if err != nil || out.State != p.Succeeded {
			t.Fatal("large result not recorded", err)
		}
	}
	info, err := os.Stat(filepath.Join(d.config.StateDir, "registry.json"))
	if err != nil || info.Size() <= 1<<20 {
		t.Fatal("test did not exceed credential limit")
	}
	d = reopen(t, d)
	out, err := d.Reconcile(t.Context(), in)
	if err != nil || out.State != p.Succeeded {
		t.Fatal("restart lost completed result", err)
	}
}
