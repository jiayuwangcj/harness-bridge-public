package integration_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func TestRecoveryFaultsNeverUnlockOrRepeatExecution(t *testing.T) {
	cases := []struct {
		name string
		read func(context.Context, port.Invocation) (p.Outcome, error)
	}{
		{"timeout_or_disconnect", func(context.Context, port.Invocation) (p.Outcome, error) { return p.Outcome{}, p.ErrUnavailable }},
		{"native_proof_missing", func(context.Context, port.Invocation) (p.Outcome, error) { return p.Outcome{}, p.ErrNotFound }},
		{"unsupported", func(context.Context, port.Invocation) (p.Outcome, error) { return p.Outcome{}, p.ErrUnsupported }},
		{"native_running", func(context.Context, port.Invocation) (p.Outcome, error) { return p.Outcome{State: p.Running}, nil }},
		{"native_unknown", func(context.Context, port.Invocation) (p.Outcome, error) { return p.Outcome{State: p.Unknown}, nil }},
		{"invalid_state", func(context.Context, port.Invocation) (p.Outcome, error) { return p.Outcome{State: "invented"}, nil }},
		{"invalid_result", func(context.Context, port.Invocation) (p.Outcome, error) {
			return p.Outcome{State: p.Succeeded, Result: p.Result{Output: json.RawMessage("broken")}}, nil
		}},
		{"adapter_panic", func(context.Context, port.Invocation) (p.Outcome, error) { panic("synthetic") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			x, _, _ := recoveryProvider()
			x.reconcile = tc.read
			providers := registry.New()
			check(t, providers.Register(x))
			db := localDB(t)
			journal, err := node.NewJournal(t.Context(), db)
			check(t, err)
			executor, err := node.NewExecutor(t.Context(), "local", 1, providers, journal, []node.LocalWorkspace{{ID: "primary", Path: t.TempDir(), Resource: "worktree"}}, nil, nil)
			check(t, err)
			store := localStore(t)
			n, err := store.Register(t.Context(), executor.Node)
			check(t, err)
			r := request("frontend-a", n.ID, "agent", "test.agent.v1")
			r.Session = "logical"
			task, err := store.Submit(t.Context(), p.Principal{ID: "frontend-a", Role: "frontend"}, r)
			check(t, err)
			assigned, err := store.Claim(t.Context(), n.ID, n.Epoch)
			check(t, err)
			check(t, executor.Start(t.Context(), *assigned))
			check(t, executor.Wait(t.Context()))
			before, err := journal.Get(t.Context(), task.ID)
			check(t, err)
			if before.State != p.Unknown {
				t.Fatal("uncertain execution not recorded")
			}
			for range 2 {
				if _, err := executor.Manage(t.Context(), operation(task), ""); err == nil {
					t.Fatal("failed reconciliation reported completion")
				}
			}
			after, err := journal.Get(t.Context(), task.ID)
			check(t, err)
			if after.State != p.Unknown || after.Sequence != before.Sequence || x.calls.Load() != 1 {
				t.Fatal("failed recovery modified proof or replayed provider")
			}
			// After the dependency returns, a fresh management operation can recover.
			x.reconcile = func(context.Context, port.Invocation) (p.Outcome, error) {
				return p.Outcome{State: p.Failed, Result: p.Result{ErrorCode: "native_proven_failed"}}, nil
			}
			// Inject a local durable-write failure after native confirmation.
			_, err = db.Exec("CREATE TRIGGER fail_recovery BEFORE INSERT ON node_events WHEN NEW.sequence>3 BEGIN SELECT RAISE(ABORT,'synthetic write failure'); END")
			check(t, err)
			if _, err := executor.Manage(t.Context(), operation(task), ""); err == nil {
				t.Fatal("failed durable recording reported recovery")
			}
			after, err = journal.Get(t.Context(), task.ID)
			check(t, err)
			if after.State != p.Unknown {
				t.Fatal("failed commit released claims")
			}
			_, err = db.Exec("DROP TRIGGER fail_recovery")
			check(t, err)
			_, err = executor.Manage(t.Context(), operation(task), "")
			check(t, err)
			after, err = journal.Get(t.Context(), task.ID)
			check(t, err)
			if after.State != p.Failed || x.calls.Load() != 1 {
				t.Fatal("fresh recovery could not finish")
			}
		})
	}
}
func TestFreshAgentRecoversFailureBeforeDispatchAndCannotTrustProviderErrorCode(t *testing.T) {
	for _, dispatched := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_dispatch", true: "forged_marker_after_dispatch"}[dispatched], func(t *testing.T) {
			x, _, _ := recoveryProvider()
			providers := registry.New()
			check(t, providers.Register(x))
			db := localDB(t)
			journal, err := node.NewJournal(t.Context(), db)
			check(t, err)
			executor, err := node.NewExecutor(t.Context(), "local", 1, providers, journal, []node.LocalWorkspace{{ID: "primary", Path: t.TempDir(), Resource: "worktree"}}, nil, nil)
			check(t, err)
			store := localStore(t)
			n, err := store.Register(t.Context(), executor.Node)
			check(t, err)
			r := request("frontend-a", n.ID, "agent", "test.agent.v1")
			r.Session = "logical"
			task, err := store.Submit(t.Context(), p.Principal{ID: "frontend-a", Role: "frontend"}, r)
			check(t, err)
			assigned, err := store.Claim(t.Context(), n.ID, n.Epoch)
			check(t, err)
			_, err = journal.Accept(t.Context(), *assigned)
			check(t, err)
			if dispatched {
				check(t, journal.Append(t.Context(), task.ID, p.Running, nil))
				check(t, journal.Append(t.Context(), task.ID, p.Unknown, &p.Result{ErrorCode: "node_restarted_before_native_dispatch"}))
			}
			check(t, journal.Recover(t.Context()))
			_, err = executor.Manage(t.Context(), operation(task), "")
			after, readErr := journal.Get(t.Context(), task.ID)
			check(t, readErr)
			if dispatched {
				if err == nil || after.State != p.Unknown {
					t.Fatal("provider marker bypassed native proof")
				}
			} else {
				if err != nil || after.State != p.Failed || after.Result.ErrorCode != "native_not_dispatched" {
					t.Fatal("pre-dispatch failure could not recover", err)
				}
			}
			if x.calls.Load() != 0 {
				t.Fatal("recovery entered provider Execute")
			}
		})
	}
}
