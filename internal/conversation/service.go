// Package conversation owns durable, source-bound card operations without
// depending on a chat platform, provider or optional Hub.
package conversation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type record struct {
	Request p.CardOperation `json:"request"`
	Status  p.CardStatus    `json:"status"`
	Message string          `json:"message,omitempty"`
}
type Service struct {
	db        *sql.DB
	origins   []p.Origin
	parents   port.Querier
	transport port.CardTransport
	mu        sync.Mutex
	locks     sync.Map
}

func Open(ctx context.Context, db *sql.DB, origins []p.Origin, parents port.Querier, transport port.CardTransport) (*Service, error) {
	if db == nil || len(origins) == 0 || parents == nil || transport == nil {
		return nil, p.ErrInvalid
	}
	for _, o := range origins {
		if o.Validate() != nil {
			return nil, p.ErrInvalid
		}
	}
	_, e := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_card_operations(id TEXT PRIMARY KEY,handle TEXT NOT NULL,parent TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL);`)
	if e != nil {
		return nil, p.ErrUnavailable
	}
	s := &Service{db: db, origins: origins, parents: parents, transport: transport}
	rows, e := db.QueryContext(ctx, "SELECT data FROM hb_card_operations WHERE state='sending'")
	if e != nil {
		return nil, p.ErrUnavailable
	}
	var interrupted []record
	for rows.Next() {
		var raw string
		var r record
		if rows.Scan(&raw) != nil || json.Unmarshal([]byte(raw), &r) != nil {
			rows.Close()
			return nil, p.ErrUnavailable
		}
		interrupted = append(interrupted, r)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, p.ErrUnavailable
	}
	for _, r := range interrupted {
		r.Status.State = "unknown"
		r.Status.ErrorCode = "interrupted_do_not_repeat"
		if s.save(ctx, r) != nil {
			return nil, p.ErrUnavailable
		}
	}
	return s, nil
}
func (s *Service) load(ctx context.Context, id string) (record, error) {
	var r record
	var raw string
	e := s.db.QueryRowContext(ctx, "SELECT data FROM hb_card_operations WHERE id=?", id).Scan(&raw)
	if errors.Is(e, sql.ErrNoRows) {
		return r, p.ErrNotFound
	}
	if e != nil || json.Unmarshal([]byte(raw), &r) != nil {
		return r, p.ErrUnavailable
	}
	return r, nil
}
func (s *Service) save(ctx context.Context, r record) error {
	raw, _ := json.Marshal(r)
	_, e := s.db.ExecContext(ctx, "UPDATE hb_card_operations SET state=?,data=? WHERE id=?", r.Status.State, string(raw), r.Request.ID)
	if e != nil {
		return p.ErrUnavailable
	}
	return nil
}
func (s *Service) Operation(ctx context.Context, o p.CardOperation) (p.CardStatus, error) {
	if o.Validate() != nil {
		return p.CardStatus{}, p.ErrInvalid
	}
	allowed := false
	for _, a := range s.origins {
		allowed = allowed || a == o.Origin
	}
	if !allowed {
		return p.CardStatus{}, p.ErrForbidden
	}
	t, e := s.parents.Get(ctx, o.Parent)
	if e != nil {
		return p.CardStatus{}, p.ErrForbidden
	}
	if t.ID != o.Parent || t.Attempt != o.Attempt || t.Request.Origin != o.Origin || t.Request.Parent != "" || t.Request.RequestID == "" {
		return p.CardStatus{}, p.ErrForbidden
	}
	key := o.Handle
	if key == "" {
		key = o.ID
	}
	l, _ := s.locks.LoadOrStore(key, new(sync.Mutex))
	lock := l.(*sync.Mutex)
	lock.Lock()
	defer lock.Unlock()
	if ctx.Err() != nil {
		return p.CardStatus{}, p.ErrUnavailable
	}
	s.mu.Lock()
	// Status reads and duplicate operations are safe even after the parent ends.
	if o.Action == "status" {
		r, e := s.load(ctx, o.Handle)
		s.mu.Unlock()
		if e != nil {
			return p.CardStatus{}, e
		}
		if r.Request.Origin != o.Origin {
			return p.CardStatus{}, p.ErrForbidden
		}
		// A card handle reports its latest mutation, not an old successful
		// send that would conceal an uncertain update. An operation ID reports
		// precisely that operation.
		if r.Request.Action == "send" {
			var raw string
			if s.db.QueryRowContext(ctx, "SELECT data FROM hb_card_operations WHERE handle=? ORDER BY rowid DESC LIMIT 1", o.Handle).Scan(&raw) != nil || json.Unmarshal([]byte(raw), &r) != nil {
				return p.CardStatus{}, p.ErrUnavailable
			}
		}
		return r.Status, nil
	}
	prior, e := s.load(ctx, o.ID)
	if e == nil {
		s.mu.Unlock()
		if p.Fingerprint(prior.Request) != p.Fingerprint(o) {
			return p.CardStatus{}, p.ErrConflict
		}
		return prior.Status, nil
	}
	if !errors.Is(e, p.ErrNotFound) {
		s.mu.Unlock()
		return p.CardStatus{}, e
	}
	if t.State != p.Dispatching && t.State != p.Accepted && t.State != p.Running {
		s.mu.Unlock()
		return p.CardStatus{}, p.ErrConflict
	}
	message := ""
	if o.Action == "update" {
		r, err := s.load(ctx, o.Handle)
		if err != nil {
			s.mu.Unlock()
			return p.CardStatus{}, err
		}
		if r.Request.Action != "send" || r.Request.Origin != o.Origin {
			s.mu.Unlock()
			return p.CardStatus{}, p.ErrForbidden
		}
		if r.Status.State != "delivered" || r.Message == "" {
			s.mu.Unlock()
			return p.CardStatus{}, p.ErrConflict
		}
		// An ambiguous previous update must be reconciled before another update.
		var n int
		if s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_card_operations WHERE handle=? AND state IN ('sending','unknown')", o.Handle).Scan(&n) != nil {
			s.mu.Unlock()
			return p.CardStatus{}, p.ErrUnavailable
		}
		if n > 0 {
			s.mu.Unlock()
			return p.CardStatus{}, p.ErrConflict
		}
		message = r.Message
	}
	var count int
	if s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_card_operations WHERE parent=?", o.Parent).Scan(&count) != nil {
		s.mu.Unlock()
		return p.CardStatus{}, p.ErrUnavailable
	}
	if count >= 12 {
		s.mu.Unlock()
		return p.CardStatus{}, p.ErrConflict
	}
	handle := o.Handle
	if handle == "" {
		handle = o.ID
	}
	r := record{Request: o, Status: p.CardStatus{Version: p.CardVersion, Operation: o.ID, Handle: handle, State: "sending"}, Message: message}
	raw, _ := json.Marshal(r)
	_, e = s.db.ExecContext(ctx, "INSERT INTO hb_card_operations(id,handle,parent,state,data) VALUES(?,?,?,?,?)", o.ID, handle, o.Parent, "sending", string(raw))
	s.mu.Unlock()
	if e != nil {
		return p.CardStatus{}, p.ErrUnavailable
	}
	// No retry. A lost response may already have changed the external card.
	message, e = s.transport.Apply(ctx, o, t, message)
	r.Status.State = "delivered"
	r.Message = message
	if e != nil || message == "" {
		r.Status.State = "unknown"
		r.Status.ErrorCode = "delivery_unconfirmed_do_not_repeat"
		var rejected *port.CardRejected
		if errors.As(e, &rejected) {
			r.Status.State = "rejected"
			r.Status.ErrorCode = rejected.Code
		}
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.save(cleanup, r) != nil {
		return p.CardStatus{}, p.ErrUnavailable
	}
	return r.Status, nil
}
