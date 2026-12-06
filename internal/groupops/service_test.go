package groupops

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type parents struct{ task p.Task }

func (q *parents) Get(context.Context, string) (p.Task, error) { return q.task, nil }

type transport struct {
	reads, writes, creates int
	value                  p.ConversationField
	readErr, writeErr      error
	afterWrite             func()
}

func (t *transport) ReadConversationField(_ context.Context, _ p.Origin, field string) (p.ConversationField, error) {
	t.reads++
	v := t.value
	v.Name = field
	return v, t.readErr
}
func (t *transport) WriteConversationField(_ context.Context, _ p.Origin, c p.ConversationChange, _ p.ConversationField) (p.ConversationField, error) {
	t.writes++
	t.value = p.ConversationField{Name: c.Field, Value: c.Value}
	if t.afterWrite != nil {
		t.afterWrite()
	}
	return t.value, t.writeErr
}
func (t *transport) CreateConversation(_ context.Context, o p.Origin, id, name string) (p.Origin, error) {
	t.creates++
	o.Kind, o.Chat, o.Thread = "group", "created-group", ""
	if t.afterWrite != nil {
		t.afterWrite()
	}
	return o, t.writeErr
}

func fixture(t *testing.T) (*Service, *parents, *transport, p.GroupOperation) {
	t.Helper()
	db, err := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "groups.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`CREATE TABLE hb_feishu_group_operations(id TEXT PRIMARY KEY,scope TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	o := p.Origin{Frontend: "front", Platform: "fake", App: "app", Tenant: "tenant", Actor: "actor", Kind: "group", Chat: "group"}
	q := &parents{p.Task{ID: "parent", Attempt: "attempt", State: p.Running, Request: p.Request{Origin: o, RequestID: "message"}}}
	remote := &transport{}
	s := &Service{DB: db, Parents: q, Fields: remote, Creator: remote, Active: &sync.Map{}, Authorize: func(v p.Origin) bool { return v == q.task.Request.Origin }}
	return s, q, remote, p.GroupOperation{Version: p.GroupVersion, ID: p.Key("set"), Parent: q.task.ID, Attempt: q.task.Attempt, Origin: o, Action: "set", Field: "name", Value: "Project group"}
}
func freshParent(q *parents, o p.GroupOperation) p.GroupOperation {
	q.task.ID = "new-agent"
	q.task.Attempt = "new-attempt"
	o.Parent = q.task.ID
	o.Attempt = q.task.Attempt
	return o
}

func TestMetadataLostResponseRestartFreshAgentAndIsolation(t *testing.T) {
	s, q, remote, o := fixture(t)
	remote.writeErr = p.ErrUnavailable
	v, err := s.GroupOperation(t.Context(), o)
	if err != nil || v.State != "unknown" || remote.writes != 1 {
		t.Fatal("uncertain mutation", err)
	}
	if _, err = s.GroupOperation(t.Context(), o); err != nil || remote.writes != 1 {
		t.Fatal("duplicate replay", err)
	}
	changed := o
	changed.ID = p.Key("new-request")
	changed.Value = "Overwrite"
	if _, err = s.GroupOperation(t.Context(), changed); !errors.Is(err, p.ErrConflict) {
		t.Fatal("unknown overwritten")
	}
	copy := *s
	copy.Active = &sync.Map{}
	s = &copy
	query := freshParent(q, o)
	query.Action = "status"
	query.Operation = o.ID
	query.ID = p.Key("status")
	query.Field = ""
	query.Value = ""
	for _, mutate := range []func(*p.Origin){func(v *p.Origin) { v.Chat = "foreign" }, func(v *p.Origin) { v.App = "foreign" }, func(v *p.Origin) { v.Tenant = "foreign" }, func(v *p.Origin) { v.Actor = "foreign" }, func(v *p.Origin) { v.Frontend = "foreign" }} {
		bad := query
		mutate(&bad.Origin)
		q.task.Request.Origin = bad.Origin
		reads := remote.reads
		if _, err = s.GroupOperation(t.Context(), bad); !errors.Is(err, p.ErrForbidden) || remote.reads != reads {
			t.Fatal("cross-origin recovery")
		}
	}
	q.task.Request.Origin = o.Origin
	v, err = s.GroupOperation(t.Context(), query)
	if err != nil || v.State != "succeeded" || remote.writes != 1 {
		t.Fatal("read-only recovery failed", err)
	}
}

func TestCreateRegistrationFailureFreshAgentResumesWithoutCreatingAgain(t *testing.T) {
	s, q, remote, o := fixture(t)
	o.Action, o.Field, o.Value = "create", "", "New group"
	q.task.Request.Origin.Kind = "p2p"
	o.Origin = q.task.Request.Origin
	registrations := 0
	s.Register = func(_ context.Context, g p.Origin) error {
		registrations++
		if g.Kind != "group" || g.Actor != o.Origin.Actor {
			t.Fatal("unbound group")
		}
		if registrations == 1 {
			return p.ErrUnavailable
		}
		return nil
	}
	v, err := s.GroupOperation(t.Context(), o)
	if err != nil || v.State != "created" || v.Chat == "" || remote.creates != 1 {
		t.Fatal("create lost", err)
	}
	copy := *s
	copy.Active = &sync.Map{}
	s = &copy
	query := freshParent(q, o)
	query.Action, query.Value, query.Operation = "status", "", o.ID
	v, err = s.GroupOperation(t.Context(), query)
	if err != nil || v.State != "succeeded" || !v.ProjectRegistered || remote.creates != 1 || registrations != 2 {
		t.Fatal("registration replayed creation", err)
	}
}

func TestUnknownCreateAndLocalAckLossNeverReplay(t *testing.T) {
	for _, failure := range []string{"lost-response", "local-save"} {
		t.Run(failure, func(t *testing.T) {
			s, q, remote, o := fixture(t)
			o.Action, o.Field = "create", ""
			remote.writeErr = p.ErrUnavailable
			if failure == "local-save" {
				remote.writeErr = nil
				remote.afterWrite = func() {
					_, err := s.DB.Exec(`CREATE TRIGGER fail_ack BEFORE UPDATE ON hb_feishu_group_operations BEGIN SELECT RAISE(FAIL,'synthetic'); END`)
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			v, err := s.GroupOperation(t.Context(), o)
			if err != nil || v.State != "unknown" || remote.creates != 1 {
				t.Fatal("uncertain create lost", err)
			}
			_, _ = s.DB.Exec("DROP TRIGGER IF EXISTS fail_ack")
			copy := *s
			copy.Active = &sync.Map{}
			s = &copy
			query := freshParent(q, o)
			query.Action, query.Value, query.Operation = "status", "", o.ID
			v, err = s.GroupOperation(t.Context(), query)
			if err != nil || v.State != "unknown" || remote.creates != 1 {
				t.Fatal("recovery repeated create", err)
			}
			next := query
			next.Action, next.Operation, next.Value, next.ID = "create", "", "Another group", p.Key("another")
			if _, err = s.GroupOperation(t.Context(), next); !errors.Is(err, p.ErrConflict) || remote.creates != 1 {
				t.Fatal("unknown create repeated")
			}
		})
	}
}

func TestMetadataReadFailureDeniedWriteTerminalParentAndStrictIdentity(t *testing.T) {
	s, q, remote, o := fixture(t)
	remote.readErr = p.ErrUnavailable
	if _, err := s.GroupOperation(t.Context(), o); err == nil || remote.writes != 0 {
		t.Fatal("read failure mutated")
	}
	remote.readErr = nil
	q.task.State = p.Succeeded
	if _, err := s.GroupOperation(t.Context(), o); !errors.Is(err, p.ErrConflict) {
		t.Fatal("terminal task wrote")
	}
	q.task.State = p.Running
	bad := o
	bad.Attempt = "foreign"
	if _, err := s.GroupOperation(t.Context(), bad); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("foreign attempt wrote")
	}
	q.task.Request.Parent = "delegated"
	if _, err := s.GroupOperation(t.Context(), o); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("delegation wrote")
	}
	q.task.Request.Parent = ""
	remote.writeErr = p.ErrForbidden
	v, err := s.GroupOperation(t.Context(), o)
	if err != nil || v.State != "rejected" {
		t.Fatal("permission not reported", err)
	}
	o.Value = "altered same ID"
	if _, err := s.GroupOperation(t.Context(), o); !errors.Is(err, p.ErrConflict) {
		t.Fatal("ID reuse changed request")
	}
}

func TestTrustedManagementCreateNeedsNoEngineeringTask(t *testing.T) {
	s, _, remote, o := fixture(t)
	s.Parents = nil
	v, err := s.Create(t.Context(), o.ID, o.Origin, "New group")
	if err != nil || v.State != "succeeded" || remote.creates != 1 {
		t.Fatal("management create", err)
	}
	v, err = s.Status(t.Context(), o.ID, o.Origin)
	if err != nil || v.State != "succeeded" || remote.creates != 1 {
		t.Fatal("management status", err)
	}
	raw, _ := json.Marshal(v)
	if !json.Valid(raw) {
		t.Fatal("invalid response")
	}
}
