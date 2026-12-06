package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/direct"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func recoveryProvider() (*provider, *atomic.Int64, *atomic.Bool) {
	reads, available := &atomic.Int64{}, &atomic.Bool{}
	x := &provider{id: "agent", capability: "test.agent.v1", kind: "agent"}
	x.run = func(context.Context, port.Invocation) (p.Result, error) { return p.Result{}, p.ErrUnavailable }
	x.reconcile = func(_ context.Context, in port.Invocation) (p.Outcome, error) {
		reads.Add(1)
		if !available.Load() {
			return p.Outcome{}, p.ErrUnavailable
		}
		return p.Outcome{State: p.Succeeded, Result: p.Result{Output: in.Task.Request.Input}}, nil
	}
	return x, reads, available
}
func operation(task p.Task) p.AgentOperation {
	r := task.Request
	raw, _ := json.Marshal(map[string]string{"task": task.ID})
	return p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "reconcile", Arguments: raw}
}
func recoveryHub(t *testing.T, postgres bool) {
	custom := map[string]*provider{}
	availability := map[string]*atomic.Bool{}
	for _, n := range []string{"alpha", "beta"} {
		x, _, ready := recoveryProvider()
		custom[n+"/agent"], availability[n] = x, ready
	}
	var e *environment
	if postgres {
		e = clusterStore(t, custom, postgresStore(t))
	} else {
		e = cluster(t, custom)
	}
	for _, n := range []string{"alpha", "beta"} {
		for _, f := range []string{"frontend-a", "frontend-b"} {
			t.Run(n+"/"+f, func(t *testing.T) {
				availability[n].Store(false)
				r := request(f, n, "agent", "test.agent.v1")
				r.Session = p.ID()
				e.service.Policy = append(e.service.Policy.(coordinator.ACL), coordinator.Grant{Subject: f, Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session})
				task, err := e.clients[f].Submit(t.Context(), r)
				check(t, err)
				eventually(t, func() bool {
					old, err := e.clients[f].Get(t.Context(), task.ID)
					return err == nil && old.State == p.Unknown
				})
				// A completely new caller knows only the public task ID and its own
				// authorized source. It shares no failed provider/planner session.
				fresh, err := client.New(e.server.URL, strings.Repeat(f, 5))
				check(t, err)
				op := operation(task)
				if _, err := fresh.Manage(t.Context(), op, ""); err == nil {
					t.Fatal("missing native proof reported recovery")
				}
				busy, err := e.store.SessionBusy(t.Context(), r)
				check(t, err)
				if !busy {
					t.Fatal("failed reconciliation released claims")
				}
				for _, mutate := range []func(*p.AgentOperation){
					func(o *p.AgentOperation) { o.Origin.Actor = "foreign" },
					func(o *p.AgentOperation) { o.Origin.Thread = "foreign" },
					func(o *p.AgentOperation) { o.Workspace = "secondary" },
					func(o *p.AgentOperation) { o.Session = "foreign" },
				} {
					wrong := op
					mutate(&wrong)
					if _, err := fresh.Manage(t.Context(), wrong, ""); !errors.Is(err, p.ErrForbidden) {
						t.Fatalf("cross-scope recovery: %v", err)
					}
				}
				availability[n].Store(true)
				before := custom[n+"/agent"].calls.Load()
				for range 2 {
					_, err := fresh.Manage(t.Context(), op, "")
					check(t, err)
				}
				if terminal(t, fresh, task.ID).State != p.Succeeded || custom[n+"/agent"].calls.Load() != before {
					t.Fatal("recovery executed provider again")
				}
				eventually(t, func() bool { busy, err := e.store.SessionBusy(t.Context(), r); return err == nil && !busy })
				deliveries, err := fresh.Deliveries(t.Context())
				check(t, err)
				count := 0
				for _, d := range deliveries {
					if d.TaskID == task.ID {
						count++
					}
				}
				if count != 1 {
					t.Fatal("recovery duplicated/lost final delivery", count)
				}
			})
		}
	}
}
func TestFreshAgentRecoveryEveryHubInstanceSQLite(t *testing.T)     { recoveryHub(t, false) }
func TestFreshAgentRecoveryEveryHubInstancePostgreSQL(t *testing.T) { recoveryHub(t, true) }

func TestFreshAgentRecoveryIndependentDirectInstances(t *testing.T) {
	for _, instance := range []string{"instance-a", "instance-b"} {
		t.Run(instance, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			store := localStore(t)
			x, _, ready := recoveryProvider()
			providers := registry.New()
			check(t, providers.Register(x))
			journal, err := node.NewJournal(ctx, localDB(t))
			check(t, err)
			executor, err := node.NewExecutor(ctx, instance, 1, providers, journal, []node.LocalWorkspace{{ID: "primary", Path: t.TempDir(), Resource: "local-worktree"}}, nil, nil)
			check(t, err)
			who := p.Principal{ID: "frontend-a", Role: "frontend"}
			r := request(who.ID, instance, "agent", "test.agent.v1")
			r.Session = "synthetic-logical-session"
			acl := coordinator.ACL{{Subject: who.ID, Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session}}
			service := &coordinator.Service{Store: store, Policy: acl}
			server := httptest.NewServer((&httpapi.API{Service: service, Auth: coordinator.Tokens{{ID: who.ID, Role: who.Role, Token: strings.Repeat("private-test-token", 3)}}, Manager: executor}).Handler())
			defer server.Close()
			done := make(chan error, 1)
			go func() { done <- (direct.Runner{Store: store, Executor: executor}).Run(ctx) }()
			t.Cleanup(func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
				_ = executor.Wait(context.Background())
			})
			eventually(t, func() bool { nodes, _ := store.Nodes(ctx); return len(nodes) == 1 })
			first, err := client.New(server.URL, strings.Repeat("private-test-token", 3))
			check(t, err)
			task, err := first.Submit(ctx, r)
			check(t, err)
			eventually(t, func() bool { old, err := first.Get(ctx, task.ID); return err == nil && old.State == p.Unknown })
			// Simulate a node restart boundary after Execute has returned.
			check(t, executor.Wait(ctx))
			check(t, journal.Recover(ctx))
			fresh, err := client.New(server.URL, strings.Repeat("private-test-token", 3))
			check(t, err)
			ready.Store(true)
			_, err = fresh.Manage(ctx, operation(task), "")
			check(t, err)
			if terminal(t, fresh, task.ID).State != p.Succeeded || x.calls.Load() != 1 {
				t.Fatal("direct recovery requires Hub or re-executes")
			}
		})
	}
}
