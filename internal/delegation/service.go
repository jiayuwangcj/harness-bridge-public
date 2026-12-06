// Package delegation manages durable, scope-bound handoffs to external agents.
// It knows neither chat platforms nor model providers and requires no Hub.
package delegation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Config struct {
	TimeoutSeconds    int           `json:"timeout_seconds,omitempty"`
	MaxCallsPerParent int           `json:"max_calls_per_parent,omitempty"`
	Peers             []p.AgentPeer `json:"peers"`
}

func (c Config) Validate() error {
	if len(c.Peers) == 0 || len(c.Peers) > 100 || c.TimeoutSeconds < 0 || c.TimeoutSeconds > 600 || c.MaxCallsPerParent < 0 || c.MaxCallsPerParent > 20 {
		return p.ErrInvalid
	}
	seen := map[string]bool{}
	for _, peer := range c.Peers {
		if !p.ValidPeerID(peer.ID) || seen[peer.ID] || len(peer.Description) > 1024 || peer.Subject.Kind != "bot" || peer.Subject.Namespace == "" || peer.Subject.ID == "" || len(peer.Origins) == 0 {
			return p.ErrInvalid
		}
		seen[peer.ID] = true
		for _, origin := range peer.Origins {
			if origin.Validate() != nil || peer.Subject.Namespace != p.Key(origin.Platform, origin.App) || peer.Subject.ID == origin.Actor {
				return p.ErrInvalid
			}
		}
	}
	return nil
}

type Service struct {
	db         *sql.DB
	mu         sync.Mutex // Transactions are short; never held over a transport/parent call.
	config     Config
	parents    port.Querier
	transports map[string]port.PeerTransport
	clock      func() time.Time
}

func Open(ctx context.Context, db *sql.DB, config Config, parents port.Querier, transports map[string]port.PeerTransport) (*Service, error) {
	if config.Validate() != nil || parents == nil {
		return nil, p.ErrInvalid
	}
	for _, peer := range config.Peers {
		if transports[peer.ID] == nil {
			return nil, p.ErrInvalid
		}
	}
	if config.TimeoutSeconds == 0 {
		config.TimeoutSeconds = 120
	}
	if config.MaxCallsPerParent == 0 {
		config.MaxCallsPerParent = 4
	}
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_delegations(id TEXT PRIMARY KEY,parent TEXT NOT NULL,attempt TEXT NOT NULL,target TEXT NOT NULL,peer_key TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hb_agent_replies(message TEXT PRIMARY KEY,delegation TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS hb_delegation_parent ON hb_delegations(parent,attempt,peer_key);`)
	if err != nil {
		return nil, p.ErrUnavailable
	}
	s := &Service{db: db, config: config, parents: parents, transports: transports, clock: time.Now}
	// A process died after taking send ownership. Never dispatch that row again.
	rows, err := db.QueryContext(ctx, "SELECT data FROM hb_delegations WHERE state='sending'")
	if err != nil {
		return nil, p.ErrUnavailable
	}
	var interrupted []p.Delegation
	for rows.Next() {
		var raw string
		if rows.Scan(&raw) != nil {
			rows.Close()
			return nil, p.ErrUnavailable
		}
		var d p.Delegation
		if json.Unmarshal([]byte(raw), &d) != nil {
			rows.Close()
			return nil, p.ErrUnavailable
		}
		interrupted = append(interrupted, d)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, p.ErrUnavailable
	}
	for _, d := range interrupted {
		d.Status.State = "unknown"
		d.Status.ErrorCode = "send_interrupted"
		if s.save(ctx, d) != nil {
			return nil, p.ErrUnavailable
		}
	}
	return s, nil
}

func (s *Service) peer(r p.DelegationRequest) (p.AgentPeer, error) {
	for _, peer := range s.config.Peers {
		if peer.ID == r.Target {
			for _, o := range peer.Origins {
				if o == r.Origin {
					return peer, nil
				}
			}
		}
	}
	return p.AgentPeer{}, p.ErrForbidden
}
func (s *Service) parent(ctx context.Context, r p.DelegationRequest) (p.Task, error) {
	if _, err := s.peer(r); err != nil {
		return p.Task{}, err
	}
	t, err := s.parents.Get(ctx, r.Parent)
	if err != nil {
		if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrNotFound) {
			return p.Task{}, p.ErrForbidden
		}
		return p.Task{}, p.ErrUnavailable
	}
	if t.ID != r.Parent || t.Attempt != r.Attempt || t.Request.Origin != r.Origin || t.Request.Parent != "" || r.Requester != p.UserSubject(t.Request.Origin) {
		return p.Task{}, p.ErrForbidden
	}
	return t, nil
}
func (s *Service) load(ctx context.Context, id string) (p.Delegation, error) {
	var raw string
	var d p.Delegation
	err := s.db.QueryRowContext(ctx, "SELECT data FROM hb_delegations WHERE id=?", id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return d, p.ErrNotFound
	}
	if err != nil || json.Unmarshal([]byte(raw), &d) != nil {
		return d, p.ErrUnavailable
	}
	return d, nil
}
func (s *Service) save(ctx context.Context, d p.Delegation) error {
	raw, _ := json.Marshal(d)
	_, err := s.db.ExecContext(ctx, "UPDATE hb_delegations SET state=?,data=? WHERE id=?", d.Status.State, string(raw), d.Request.ID)
	if err != nil {
		return p.ErrUnavailable
	}
	return nil
}
func (s *Service) expire(d *p.Delegation) {
	if s.clock().Before(d.Deadline) || d.Status.State == "reply_received" || d.Status.State == "cancelled" || d.Status.State == "rejected" {
		return
	}
	if d.Status.State == "queued" {
		d.Status.State = "rejected"
		d.Status.ErrorCode = "deadline_before_send"
	} else {
		d.Status.State = "unknown"
		d.Status.ErrorCode = "reply_deadline"
	}
}
func (s *Service) SubmitDelegation(ctx context.Context, r p.DelegationRequest) (p.DelegationStatus, error) {
	if r.Validate() != nil {
		return p.DelegationStatus{}, p.ErrInvalid
	}
	peer, err := s.peer(r)
	if err != nil {
		return p.DelegationStatus{}, err
	}
	parent, err := s.parent(ctx, r)
	if err != nil {
		return p.DelegationStatus{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous, err := s.load(ctx, r.ID); err == nil {
		if previous.Peer != peer.Subject {
			return p.DelegationStatus{}, p.ErrForbidden
		}
		if p.Fingerprint(previous.Request) != p.Fingerprint(r) {
			return p.DelegationStatus{}, p.ErrConflict
		}
		s.expire(&previous)
		err = s.save(ctx, previous)
		return previous.Status, err
	} else if !errors.Is(err, p.ErrNotFound) {
		return p.DelegationStatus{}, err
	}
	if parent.State != p.Running {
		return p.DelegationStatus{}, p.ErrForbidden
	}
	var count, busy int
	if err = s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_delegations WHERE parent=? AND attempt=?", r.Parent, r.Attempt).Scan(&count); err != nil {
		return p.DelegationStatus{}, p.ErrUnavailable
	}
	if err = s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_delegations WHERE parent=? AND attempt=? AND peer_key=? AND state NOT IN ('reply_received','rejected')", r.Parent, r.Attempt, p.Fingerprint(peer.Subject)).Scan(&busy); err != nil {
		return p.DelegationStatus{}, p.ErrUnavailable
	}
	if count >= s.config.MaxCallsPerParent || busy > 0 {
		return p.DelegationStatus{}, p.ErrConflict
	}
	d := p.Delegation{Request: r, Peer: peer.Subject, Anchor: parent.Request.RequestID, Deadline: s.clock().Add(time.Duration(s.config.TimeoutSeconds) * time.Second), Status: p.DelegationStatus{ID: r.ID, State: "queued"}}
	raw, _ := json.Marshal(d)
	_, err = s.db.ExecContext(ctx, "INSERT INTO hb_delegations(id,parent,attempt,target,peer_key,state,data) VALUES(?,?,?,?,?,?,?)", r.ID, r.Parent, r.Attempt, r.Target, p.Fingerprint(peer.Subject), d.Status.State, string(raw))
	if err != nil {
		return p.DelegationStatus{}, p.ErrUnavailable
	}
	return d.Status, nil
}
func (s *Service) status(ctx context.Context, id string, cancel bool) (p.DelegationStatus, error) {
	if !p.ValidDelegationID(id) {
		return p.DelegationStatus{}, p.ErrInvalid
	}
	s.mu.Lock()
	d, err := s.load(ctx, id)
	s.mu.Unlock()
	if err != nil {
		return p.DelegationStatus{}, err
	}
	if _, err = s.parent(ctx, d.Request); err != nil {
		return p.DelegationStatus{}, err
	}
	peer, err := s.peer(d.Request)
	if err != nil || peer.Subject != d.Peer {
		return p.DelegationStatus{}, p.ErrForbidden
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err = s.load(ctx, id)
	if err != nil {
		return p.DelegationStatus{}, err
	}
	s.expire(&d)
	if cancel && d.Status.State != "reply_received" && d.Status.State != "rejected" {
		d.Status.State = "cancelled"
		d.Status.ErrorCode = "local_wait_cancelled_remote_unconfirmed"
	}
	err = s.save(ctx, d)
	return d.Status, err
}
func (s *Service) DelegationStatus(ctx context.Context, id string) (p.DelegationStatus, error) {
	return s.status(ctx, id, false)
}
func (s *Service) RecoverDelegation(ctx context.Context, r p.DelegationRecovery) (p.DelegationStatus, error) {
	if r.Version != p.DelegationVersion || !p.ValidDelegationID(r.ID) || r.Origin.Validate() != nil || r.Parent == "" || r.Attempt == "" {
		return p.DelegationStatus{}, p.ErrInvalid
	}
	task, err := s.parents.Get(ctx, r.Parent)
	if err != nil {
		return p.DelegationStatus{}, err
	}
	if task.ID != r.Parent || task.Attempt != r.Attempt || task.Request.Origin != r.Origin || task.Request.Parent != "" {
		return p.DelegationStatus{}, p.ErrForbidden
	}
	s.mu.Lock()
	old, err := s.load(ctx, r.ID)
	s.mu.Unlock()
	if err != nil {
		return p.DelegationStatus{}, err
	}
	if old.Request.Origin != r.Origin {
		return p.DelegationStatus{}, p.ErrForbidden
	}
	return s.status(ctx, r.ID, r.Cancel)
}
func (s *Service) CancelDelegation(ctx context.Context, id string) (p.DelegationStatus, error) {
	return s.status(ctx, id, true)
}

// DispatchOnce owns one send. Local/database failure after ownership is unknown,
// including during shutdown; it cannot make an outbound operation replayable.
func (s *Service) DispatchOnce(ctx context.Context) error {
	s.mu.Lock()
	var id string
	err := s.db.QueryRowContext(ctx, "SELECT id FROM hb_delegations WHERE state='queued' ORDER BY rowid LIMIT 1").Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		s.mu.Unlock()
		return nil
	}
	if err != nil {
		s.mu.Unlock()
		return p.ErrUnavailable
	}
	d, err := s.load(ctx, id)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	parent, err := s.parent(ctx, d.Request)
	if err != nil {
		if errors.Is(err, p.ErrForbidden) {
			s.mu.Lock()
			defer s.mu.Unlock()
			current, e := s.load(ctx, id)
			if e != nil {
				return e
			}
			if current.Status.State == "queued" {
				current.Status.State = "rejected"
				current.Status.ErrorCode = "authorization_revoked"
				return s.save(ctx, current)
			}
			return nil
		}
		return err
	}
	s.mu.Lock()
	d, err = s.load(ctx, id)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	if d.Status.State != "queued" {
		s.mu.Unlock()
		return nil
	}
	s.expire(&d)
	peer, peerErr := s.peer(d.Request)
	if peerErr != nil || peer.Subject != d.Peer {
		d.Status.State = "rejected"
		d.Status.ErrorCode = "peer_identity_changed"
	}
	if parent.State != p.Running {
		d.Status.State = "rejected"
		d.Status.ErrorCode = "parent_not_running"
	}
	if d.Status.State != "queued" {
		err = s.save(ctx, d)
		s.mu.Unlock()
		return err
	}
	d.Status.State = "sending"
	err = s.save(ctx, d)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	sendCtx, cancel := context.WithDeadline(ctx, d.Deadline)
	receipt, sendErr := s.transports[d.Request.Target].Send(sendCtx, d)
	cancel()
	// A cancelled owner still needs its durable send observation, under a short
	// independent cleanup budget. No model or transport call runs in that budget.
	writeCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	current, err := s.load(writeCtx, id)
	if err != nil {
		return err
	}
	if receipt.Message != "" {
		current.Receipt = receipt
	}
	if current.Status.State == "sending" {
		if sendErr != nil || receipt.Message == "" || (d.Request.Origin.Thread != "" && receipt.Thread != d.Request.Origin.Thread) {
			current.Status.State = "unknown"
			current.Status.ErrorCode = "send_unconfirmed"
		} else {
			current.Status.State = "waiting"
		}
	}
	s.expire(&current)
	return s.save(writeCtx, current)
}

// AcceptReply is a durable acknowledgement and does not submit tasks or tools.
func (s *Service) AcceptReply(ctx context.Context, r p.AgentReply) error {
	if !p.ValidDelegationID(r.ID) || r.Message == "" || r.Text == "" || len(r.Text) > p.MaxDelegationText || r.Sender.Kind != "bot" || r.Origin.Actor != r.Sender.ID {
		return p.ErrForbidden
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.load(ctx, r.ID)
	if err != nil {
		return p.ErrForbidden
	}
	peer, err := s.peer(d.Request)
	if err != nil || peer.Subject != d.Peer || r.Sender != d.Peer {
		return p.ErrForbidden
	}
	expected := d.Request.Origin
	expected.Actor = r.Sender.ID
	if expected.Thread == "" && d.Receipt.Thread != "" {
		expected.Thread = d.Receipt.Thread
	}
	if expected != r.Origin || !s.clock().Before(d.Deadline) {
		return p.ErrForbidden
	}
	if d.Status.State != "sending" && d.Status.State != "waiting" && d.Status.State != "unknown" {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return p.ErrUnavailable
	}
	defer tx.Rollback()
	var other string
	err = tx.QueryRowContext(ctx, "SELECT delegation FROM hb_agent_replies WHERE message=?", p.Key(r.Origin.Frontend, r.Origin.App, r.Origin.Tenant, r.Message)).Scan(&other)
	if err == nil {
		if other == r.ID {
			return nil
		}
		return p.ErrForbidden
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return p.ErrUnavailable
	}
	d.Status.State = "reply_received"
	d.ReplyMessage = r.Message
	d.Status.Text = strings.TrimSpace(r.Text)
	d.Status.ErrorCode = ""
	raw, _ := json.Marshal(d)
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_agent_replies(message,delegation) VALUES(?,?)", p.Key(r.Origin.Frontend, r.Origin.App, r.Origin.Tenant, r.Message), r.ID); err != nil {
		return p.ErrUnavailable
	}
	if _, err = tx.ExecContext(ctx, "UPDATE hb_delegations SET state=?,data=? WHERE id=?", d.Status.State, string(raw), r.ID); err != nil {
		return p.ErrUnavailable
	}
	if tx.Commit() != nil {
		return p.ErrUnavailable
	}
	return nil
}

var _ port.AgentDelegator = (*Service)(nil)
