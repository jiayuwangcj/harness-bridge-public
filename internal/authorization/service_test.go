package authorization

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type stoppableTasks struct {
	set     taskSet
	stopped atomic.Bool
}

func (s *stoppableTasks) Get(ctx context.Context, id string) (p.Task, error) {
	t, err := s.set.Get(ctx, id)
	if s.stopped.Load() {
		t.State = p.Cancelled
	}
	return t, err
}

type taskSet map[string]p.Task

func (s taskSet) Get(_ context.Context, id string) (p.Task, error) {
	t, ok := s[id]
	if !ok {
		return p.Task{}, p.ErrNotFound
	}
	return t, nil
}

func fixture(t *testing.T) (Config, taskSet) {
	t.Helper()
	scope := Scope{Origin: p.Origin{Frontend: "feishu-fixture", Platform: "feishu", App: "fixture", Tenant: "tenant", Kind: "group", Chat: "group", Actor: "owner"}, Workspace: "project", Path: "/work/project", Node: "worker-example"}
	c := Config{StateDir: t.TempDir(), Scope: scope, Actions: map[string]Action{
		"verify-vault": {Kind: "bitwarden", Program: "/fixture/bw", Vault: "/fixture/vault"},
	}}
	first := p.Task{ID: "parent", Attempt: "attempt", State: p.Running, Request: p.Request{Origin: scope.Origin, Workspace: scope.Workspace, WorkspacePath: scope.Path, Target: p.Target{Node: scope.Node}, Session: "logical"}}
	fresh := first
	fresh.ID, fresh.Attempt = "fresh", "attempt-fresh"
	foreign := first
	foreign.ID, foreign.Attempt, foreign.Request.Origin.Thread = "foreign", "attempt-foreign", "different"
	return c, taskSet{first.ID: first, fresh.ID: fresh, foreign.ID: foreign}
}

func TestAuthorizationApprovalIsScopedAndAtMostOnceAfterRestart(t *testing.T) {
	c, tasks := fixture(t)
	s, err := open(t.Context(), c, tasks)
	if err != nil {
		t.Fatal(err)
	}
	req := Request{Action: "start", Task: "parent", Attempt: "attempt", Operation: "verify-vault"}
	started, err := s.Request(t.Context(), req)
	if err != nil || started.State != "waiting" {
		t.Fatalf("start = %+v/%v", started, err)
	}
	if res, err := s.Request(t.Context(), req); err != nil || p.Fingerprint(res) != p.Fingerprint(started) {
		t.Fatalf("duplicate request = %+v/%v", res, err)
	}
	if _, err := s.Request(t.Context(), Request{Action: "status", Task: "foreign", Attempt: "attempt-foreign", ID: started.ID}); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("foreign origin received the receipt", err)
	}
	if s.Close() != nil {
		t.Fatal("close failed")
	}
	s, err = open(t.Context(), c, tasks)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var runs atomic.Int32
	execute := func(_ context.Context, action Action, password []byte) string {
		runs.Add(1)
		if action.Kind != "bitwarden" || string(password) != "fixture-password" {
			t.Error("invalid approval context")
		}
		return ""
	}
	for range 2 {
		password := []byte("fixture-password")
		res, err := s.approve(t.Context(), started.ID, password, execute)
		if err != nil || res.State != "succeeded" || password[0] != 0 {
			t.Fatalf("approve = %+v/%v", res, err)
		}
	}
	status, err := s.Request(t.Context(), Request{Action: "status", Task: "fresh", Attempt: "attempt-fresh", ID: started.ID})
	if err != nil || status.State != "succeeded" || runs.Load() != 1 {
		t.Fatalf("status after recovery = %+v/%v, %d runs", status, err, runs.Load())
	}
}

func TestAuthorizationRefusesCancelledExpiredAndChangedOperations(t *testing.T) {
	for _, scenario := range []string{"cancelled", "expired", "config", "parent", "interrupted"} {
		t.Run(scenario, func(t *testing.T) {
			c, tasks := fixture(t)
			s, err := open(t.Context(), c, tasks)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			result, err := s.Request(t.Context(), Request{Action: "start", Task: "parent", Attempt: "attempt", Operation: "verify-vault"})
			if err != nil {
				t.Fatal(err)
			}
			wantState := scenario
			var wantErr error
			switch scenario {
			case "cancelled":
				_, err = s.Request(t.Context(), Request{Action: "cancel", Task: "parent", Attempt: "attempt", ID: result.ID})
			case "expired":
				_, err = s.db.Exec("UPDATE authorizations SET expires=? WHERE id=?", time.Now().Add(-time.Minute).Unix(), result.ID)
			case "config":
				s.config.Actions["verify-vault"] = Action{Kind: "bitwarden", Program: "/fixture/other"}
				wantState, wantErr = "waiting", p.ErrConflict
			case "parent":
				parent := tasks["parent"]
				parent.State = p.Cancelled
				tasks["parent"] = parent
				wantState, wantErr = "waiting", p.ErrConflict
			case "interrupted":
				_, err = s.db.Exec("UPDATE authorizations SET state='running',started=? WHERE id=?", time.Now().Add(-4*time.Minute).Unix(), result.ID)
				wantState = "unknown"
			}
			if err != nil {
				t.Fatal(err)
			}
			checked, err := s.approve(t.Context(), result.ID, []byte("fixture-password"), func(context.Context, Action, []byte) string {
				t.Fatal("blocked operation was executed")
				return ""
			})
			if checked.State != wantState || !errors.Is(err, wantErr) {
				t.Fatalf("approve = %+v/%v", checked, err)
			}
		})
	}
}

func TestAuthorizationRejectsUnregisteredOperations(t *testing.T) {
	c, tasks := fixture(t)
	s, err := open(t.Context(), c, tasks)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Request(t.Context(), Request{Action: "start", Task: "parent", Attempt: "attempt", Operation: "arbitrary-shell"}); !errors.Is(err, p.ErrUnsupported) {
		t.Fatalf("non-allowlisted operation = %v", err)
	}
}

func TestAuthorizationDoesNotRepeatInterruptedExecution(t *testing.T) {
	c, tasks := fixture(t)
	authority := &stoppableTasks{set: tasks}
	s, err := open(t.Context(), c, authority)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	started, err := s.Request(t.Context(), Request{Action: "start", Task: "parent", Attempt: "attempt", Operation: "verify-vault"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	out, err := s.approve(ctx, started.ID, []byte("fixture-password"), func(ctx context.Context, _ Action, _ []byte) string {
		authority.stopped.Store(true)
		<-ctx.Done()
		return "vault_unlock_failed"
	})
	if err != nil || out.State != "unknown" || ctx.Err() != nil {
		t.Fatalf("interrupted execution = %+v/%v", out, err)
	}
	if out, err = s.approve(t.Context(), started.ID, nil, func(context.Context, Action, []byte) string {
		t.Fatal("interrupted execution was repeated")
		return ""
	}); err != nil || out.State != "unknown" {
		t.Fatalf("recovery = %+v/%v", out, err)
	}
}
