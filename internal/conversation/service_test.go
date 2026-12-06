package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type parents struct{ task p.Task }

func (q *parents) Get(context.Context, string) (p.Task, error) { return q.task, nil }

type sender struct {
	calls int
	fail  error
	seen  string
}

func (s *sender) Apply(_ context.Context, _ p.CardOperation, _ p.Task, message string) (string, error) {
	s.calls++
	s.seen = message
	return "private-platform-message", s.fail
}
func fixture(t *testing.T) (*Service, *parents, *sender, p.CardOperation) {
	t.Helper()
	ctx := context.Background()
	db, e := drivers.SQLite(ctx, filepath.Join(t.TempDir(), "cards.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	o := p.Origin{Frontend: "front", Platform: "synthetic", App: "app", Tenant: "tenant", Kind: "p2p", Chat: "chat", Actor: "actor"}
	q := &parents{p.Task{ID: "parent", Attempt: "attempt", State: p.Running, Request: p.Request{Origin: o, RequestID: "anchor"}}}
	send := &sender{}
	s, e := Open(ctx, db, []p.Origin{o}, q, send)
	if e != nil {
		t.Fatal(e)
	}
	return s, q, send, p.CardOperation{Version: p.CardVersion, ID: p.Key("send"), Parent: q.task.ID, Attempt: q.task.Attempt, Origin: o, Action: "send", Card: &p.CardContent{Title: "Test", Text: "Body"}}
}
func TestCardsDurableSendUpdateAndNoReplay(t *testing.T) {
	s, q, send, o := fixture(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			r, e := s.Operation(ctx, o)
			if e != nil || r.State != "delivered" {
				t.Error("send failed", e)
			}
		})
	}
	wg.Wait()
	if send.calls != 1 {
		t.Fatal("concurrent duplicate send")
	}
	update := o
	update.ID = p.Key("update")
	update.Action = "update"
	update.Handle = o.ID
	update.Card = &p.CardContent{Text: "Updated"}
	r, e := s.Operation(ctx, update)
	if e != nil || r.State != "delivered" || send.seen != "private-platform-message" {
		t.Fatal("update not bound", e)
	}
	s, e = Open(ctx, s.db, s.origins, q, send)
	if e != nil {
		t.Fatal(e)
	}
	q.task.State = p.Succeeded
	if _, e = s.Operation(ctx, update); e != nil || send.calls != 2 {
		t.Fatal("restart replayed update", e)
	}
	status := o
	status.Action = "status"
	status.Card = nil
	status.Handle = update.ID
	r, e = s.Operation(ctx, status)
	if e != nil || r.Operation != update.ID || r.Handle != o.ID || r.State != "delivered" {
		t.Fatal("status missing", e)
	}
	raw, _ := json.Marshal(r)
	if strings.Contains(string(raw), "private-platform") {
		t.Fatal("platform message leaked")
	}
	update.Card = &p.CardContent{Text: "changed duplicate"}
	if _, e = s.Operation(ctx, update); !errors.Is(e, p.ErrConflict) {
		t.Fatal("same ID changed payload")
	}
	o.ID = p.Key("late")
	if _, e = s.Operation(ctx, o); !errors.Is(e, p.ErrConflict) {
		t.Fatal("ended parent mutated card")
	}
}
func TestCardOriginAttemptAndOwnershipIsolation(t *testing.T) {
	s, q, _, o := fixture(t)
	ctx := context.Background()
	if _, e := s.Operation(ctx, o); e != nil {
		t.Fatal(e)
	}
	for _, field := range []string{"Frontend", "Platform", "App", "Tenant", "Kind", "Chat", "Thread", "Actor"} {
		t.Run(field, func(t *testing.T) {
			other := o
			other.Action = "update"
			other.Handle = o.ID
			other.ID = p.Key(field)
			switch field {
			case "Frontend":
				other.Origin.Frontend = "other"
			case "Platform":
				other.Origin.Platform = "other"
			case "App":
				other.Origin.App = "other"
			case "Tenant":
				other.Origin.Tenant = "other"
			case "Kind":
				other.Origin.Kind = "group"
			case "Chat":
				other.Origin.Chat = "other"
			case "Thread":
				other.Origin.Thread = "other"
			case "Actor":
				other.Origin.Actor = "other"
			}
			s.origins = append(s.origins, other.Origin)
			q.task.Request.Origin = other.Origin
			if _, e := s.Operation(ctx, other); !errors.Is(e, p.ErrForbidden) {
				t.Fatal("cross-origin update admitted", e)
			}
			other.Action = "status"
			other.Card = nil
			if _, e := s.Operation(ctx, other); !errors.Is(e, p.ErrForbidden) {
				t.Fatal("cross-origin status admitted", e)
			}
		})
	}
	q.task.Request.Origin = o.Origin
	o.Attempt = "forged"
	if _, e := s.Operation(ctx, o); !errors.Is(e, p.ErrForbidden) {
		t.Fatal("forged attempt")
	}
	o.Attempt = q.task.Attempt
	q.task.Request.Parent = "child"
	if _, e := s.Operation(ctx, o); !errors.Is(e, p.ErrForbidden) {
		t.Fatal("child inherited writes")
	}
}
func TestCardUnknownRejectionAndCrashNeverReplay(t *testing.T) {
	s, q, send, o := fixture(t)
	ctx := context.Background()
	send.fail = p.ErrUnavailable
	r, e := s.Operation(ctx, o)
	if e != nil || r.State != "unknown" {
		t.Fatal("ambiguous send marked successful", e)
	}
	if _, e = s.Operation(ctx, o); e != nil || send.calls != 1 {
		t.Fatal("unknown replayed", e)
	}
	o.ID = p.Key("rejected")
	send.fail = &port.CardRejected{Code: "synthetic_permission_denied"}
	r, e = s.Operation(ctx, o)
	if e != nil || r.State != "rejected" || r.ErrorCode != "synthetic_permission_denied" {
		t.Fatal("definite rejection lost", e)
	}
	// Simulate a crash after reserving the operation and before saving a result.
	raw := record{Request: o, Status: p.CardStatus{Version: p.CardVersion, Operation: o.ID, Handle: o.ID, State: "sending"}}
	if e = s.save(ctx, raw); e != nil {
		t.Fatal(e)
	}
	s, e = Open(ctx, s.db, s.origins, q, send)
	if e != nil {
		t.Fatal(e)
	}
	r, e = s.Operation(ctx, o)
	if e != nil || r.State != "unknown" || send.calls != 2 {
		t.Fatal("crash caused a resend", e)
	}
}
func TestFreshAgentCanInspectOldCardFailureOnEachInstanceWithoutSending(t *testing.T) {
	for _, instance := range []string{"first", "second"} {
		t.Run(instance, func(t *testing.T) {
			s, q, send, op := fixture(t)
			send.fail = p.ErrUnavailable
			old, err := s.Operation(t.Context(), op)
			if err != nil || old.State != "unknown" {
				t.Fatal("expected ambiguous card", err)
			}
			q.task.ID, q.task.Attempt = "fresh-agent-parent", "fresh-agent-attempt"
			fresh := op
			fresh.Action, fresh.Parent, fresh.Attempt, fresh.Handle, fresh.Card = "status", q.task.ID, q.task.Attempt, old.Handle, nil
			s, err = Open(t.Context(), s.db, s.origins, q, send)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				status, err := s.Operation(t.Context(), fresh)
				if err != nil || status.State != "unknown" || send.calls != 1 {
					t.Fatal("fresh agent repeated/concealed failed card", err)
				}
			}
			fresh.Origin.Actor = "foreign"
			if _, err := s.Operation(t.Context(), fresh); err == nil {
				t.Fatal("foreign agent accessed card")
			}
		})
	}
}
func TestAmbiguousUpdateBlocksLaterMutationsAndOtherCardsProceed(t *testing.T) {
	s, _, send, o := fixture(t)
	ctx := context.Background()
	if _, e := s.Operation(ctx, o); e != nil {
		t.Fatal(e)
	}
	u := o
	u.Action = "update"
	u.Handle = o.ID
	u.ID = p.Key("update")
	send.fail = p.ErrUnavailable
	if r, e := s.Operation(ctx, u); e != nil || r.State != "unknown" {
		t.Fatal("expected unknown", e)
	}
	query := o
	query.Action = "status"
	query.Card = nil
	query.Handle = o.ID
	if r, e := s.Operation(ctx, query); e != nil || r.State != "unknown" || r.Operation != u.ID {
		t.Fatal("card status concealed uncertain update", e)
	}
	u.ID = p.Key("another-update")
	if _, e := s.Operation(ctx, u); !errors.Is(e, p.ErrConflict) {
		t.Fatal("overwrote ambiguous update")
	}
	send.fail = nil
	o.ID = p.Key("independent-card")
	if r, e := s.Operation(ctx, o); e != nil || r.State != "delivered" {
		t.Fatal("unrelated card blocked", e)
	}
}
