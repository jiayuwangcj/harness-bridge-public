// Package groupops owns durable group metadata and creation independently of
// the native agent and messaging platform. Unknown mutations are never replayed.
package groupops

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Record struct {
	Origin     p.Origin             `json:"origin"`
	Change     p.ConversationChange `json:"change"`
	Previous   p.ConversationField  `json:"previous"`
	Result     p.ConversationField  `json:"result"`
	Request    *p.GroupOperation    `json:"request,omitempty"`
	Created    *p.Origin            `json:"created,omitempty"`
	Registered bool                 `json:"registered,omitempty"`
}

type Service struct {
	DB        *sql.DB
	Parents   port.Querier
	Fields    port.ConversationFields
	Creator   port.ConversationCreator
	Authorize func(p.Origin) bool
	Register  port.ConversationRegistrar
	// Shared with the frontend command adapter so both entrances serialize.
	Active *sync.Map
}

func root(o p.Origin) p.Origin { o.Thread = ""; return o }

func (s *Service) load(ctx context.Context, id string) (Record, string, error) {
	var r Record
	var raw, state string
	err := s.DB.QueryRowContext(ctx, "SELECT state,data FROM hb_feishu_group_operations WHERE id=?", id).Scan(&state, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return r, state, p.ErrNotFound
	}
	if err != nil || json.Unmarshal([]byte(raw), &r) != nil {
		return r, state, p.ErrUnavailable
	}
	return r, state, nil
}
func (s *Service) save(ctx context.Context, r Record, state string) error {
	raw, _ := json.Marshal(r)
	_, err := s.DB.ExecContext(ctx, "UPDATE hb_feishu_group_operations SET state=?,data=? WHERE id=?", state, string(raw), r.Change.ID)
	return err
}
func status(r Record, state string) p.GroupStatus {
	v := p.GroupStatus{Version: p.GroupVersion, Operation: r.Change.ID, State: state, ProjectRegistered: r.Registered}
	if r.Created != nil {
		v.Chat = r.Created.Chat
	} else if state == "succeeded" {
		v.Field = &r.Result
	}
	if state == "unknown" || state == "writing" {
		v.ErrorCode = "unconfirmed_query_original_operation_do_not_repeat"
	}
	return v
}

func (s *Service) GroupOperation(ctx context.Context, o p.GroupOperation) (p.GroupStatus, error) {
	if o.Validate() != nil {
		return p.GroupStatus{}, p.ErrInvalid
	}
	if s.Authorize == nil || !s.Authorize(o.Origin) || s.Parents == nil {
		return p.GroupStatus{}, p.ErrForbidden
	}
	t, err := s.Parents.Get(ctx, o.Parent)
	if err != nil || t.ID != o.Parent || t.Attempt != o.Attempt || t.Request.Origin != o.Origin || t.Request.Parent != "" || t.Request.RequestID == "" {
		return p.GroupStatus{}, p.ErrForbidden
	}
	return s.operation(ctx, o, t.State == p.Dispatching || t.State == p.Accepted || t.State == p.Running)
}

// Create is the trusted frontend management adapter. It does not fabricate an
// engineering task or require a workspace to create a messaging group.
func (s *Service) Create(ctx context.Context, id string, origin p.Origin, name string) (p.GroupStatus, error) {
	o := p.GroupOperation{Version: p.GroupVersion, ID: id, Origin: origin, Parent: p.Key("frontend-management", id), Attempt: id, Action: "create", Value: name}
	if o.Validate() != nil {
		return p.GroupStatus{}, p.ErrInvalid
	}
	if s.Authorize == nil || !s.Authorize(origin) {
		return p.GroupStatus{}, p.ErrForbidden
	}
	return s.operation(ctx, o, true)
}

func (s *Service) Status(ctx context.Context, id string, origin p.Origin) (p.GroupStatus, error) {
	o := p.GroupOperation{Version: p.GroupVersion, ID: p.Key("group-status", id), Origin: origin, Parent: "frontend-management", Attempt: id, Action: "status", Operation: id}
	if o.Validate() != nil {
		return p.GroupStatus{}, p.ErrInvalid
	}
	if s.Authorize == nil || !s.Authorize(origin) {
		return p.GroupStatus{}, p.ErrForbidden
	}
	return s.operation(ctx, o, false)
}

func (s *Service) operation(ctx context.Context, o p.GroupOperation, mayWrite bool) (p.GroupStatus, error) {
	if o.Action == "get" {
		if s.Fields == nil {
			return p.GroupStatus{}, p.ErrUnsupported
		}
		field, err := s.Fields.ReadConversationField(ctx, root(o.Origin), o.Field)
		if err != nil {
			return p.GroupStatus{}, err
		}
		if field.Name != o.Field {
			return p.GroupStatus{}, p.ErrUnavailable
		}
		return p.GroupStatus{Version: p.GroupVersion, Operation: o.ID, State: "observed", Field: &field}, nil
	}
	scope := p.Fingerprint(root(o.Origin))
	if _, busy := s.Active.LoadOrStore(scope, true); busy {
		return p.GroupStatus{}, p.ErrConflict
	}
	defer s.Active.Delete(scope)
	if o.Action == "status" {
		r, state, err := s.load(ctx, o.Operation)
		if err != nil {
			return p.GroupStatus{}, err
		}
		if r.Origin != root(o.Origin) {
			return p.GroupStatus{}, p.ErrForbidden
		}
		if (state == "unknown" || state == "writing") && r.Change.Field != "create" && s.Fields != nil {
			observed, e := s.Fields.ReadConversationField(ctx, r.Origin, r.Change.Field)
			if e == nil && observed.Name == r.Change.Field && observed.Value == r.Change.Value {
				r.Result = observed
				state = "succeeded"
				if s.save(ctx, r, state) != nil {
					return status(r, "unknown"), nil
				}
			}
		}
		if state == "created" && r.Created != nil {
			return s.register(ctx, r)
		}
		if state == "writing" {
			state = "unknown"
			if s.save(ctx, r, state) != nil {
				return status(r, state), nil
			}
		}
		return status(r, state), nil
	}
	prior, state, err := s.load(ctx, o.ID)
	if err == nil {
		if prior.Request == nil || p.Fingerprint(*prior.Request) != p.Fingerprint(o) {
			return p.GroupStatus{}, p.ErrConflict
		}
		return status(prior, state), nil
	}
	if !errors.Is(err, p.ErrNotFound) {
		return p.GroupStatus{}, err
	}
	if !mayWrite {
		return p.GroupStatus{}, p.ErrConflict
	}
	field := o.Field
	if o.Action == "create" {
		field = "create"
	}
	var blocked bool
	if err := s.DB.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_group_operations WHERE scope=? AND state IN ('writing','unknown','created') AND json_extract(data,'$.change.field')=?)", scope, field).Scan(&blocked); err != nil {
		return p.GroupStatus{}, err
	}
	if blocked {
		return p.GroupStatus{}, p.ErrConflict
	}
	var count int
	if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_group_operations WHERE json_extract(data,'$.request.parent')=?", o.Parent).Scan(&count); err != nil {
		return p.GroupStatus{}, err
	}
	if count >= 12 {
		return p.GroupStatus{}, p.ErrConflict
	}
	r := Record{Origin: root(o.Origin), Change: p.ConversationChange{ID: o.ID, Field: field, Value: o.Value}, Request: &o}
	state = "writing"
	if o.Action == "set" {
		if s.Fields == nil {
			return p.GroupStatus{}, p.ErrUnsupported
		}
		r.Previous, err = s.Fields.ReadConversationField(ctx, r.Origin, field)
		if err != nil {
			return p.GroupStatus{}, err
		}
		if r.Previous.Name != field {
			return p.GroupStatus{}, p.ErrUnavailable
		}
		if r.Previous.Value == o.Value {
			state = "succeeded"
			r.Result = r.Previous
		}
	} else if s.Creator == nil {
		return p.GroupStatus{}, p.ErrUnsupported
	}
	raw, _ := json.Marshal(r)
	if _, err = s.DB.ExecContext(ctx, "INSERT INTO hb_feishu_group_operations(id,scope,state,data) VALUES(?,?,?,?)", o.ID, scope, state, string(raw)); err != nil {
		return p.GroupStatus{}, err
	}
	if state == "succeeded" {
		return status(r, state), nil
	}
	if o.Action == "create" {
		created, e := s.Creator.CreateConversation(ctx, r.Origin, o.ID, o.Value)
		err = e
		if err == nil {
			expected := r.Origin
			expected.Kind, expected.Chat, expected.Thread = "group", created.Chat, ""
			if created.Validate() != nil || created != expected {
				err = p.ErrUnavailable
			} else {
				r.Created = &created
				state = "created"
			}
		}
	} else {
		r.Result, err = s.Fields.WriteConversationField(ctx, r.Origin, r.Change, r.Previous)
		if err == nil && (r.Result.Name != field || r.Result.Value != o.Value) {
			err = p.ErrUnavailable
		}
		if err == nil {
			state = "succeeded"
		}
	}
	if err != nil {
		state = "unknown"
		if errors.Is(err, p.ErrInvalid) || errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrUnsupported) {
			state = "rejected"
		}
	}
	if s.save(ctx, r, state) != nil {
		return status(r, "unknown"), nil
	}
	if state == "created" {
		return s.register(ctx, r)
	}
	return status(r, state), nil
}

func (s *Service) register(ctx context.Context, r Record) (p.GroupStatus, error) {
	if s.Register != nil {
		if err := s.Register(ctx, *r.Created); err != nil {
			v := status(r, "created")
			v.ErrorCode = "created_project_registration_pending_query_status"
			return v, nil
		}
		r.Registered = true
	}
	if s.save(ctx, r, "succeeded") != nil {
		return status(r, "created"), nil
	}
	return status(r, "succeeded"), nil
}
