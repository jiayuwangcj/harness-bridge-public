package codex

import (
	"context"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (s *Provider) Reconcile(ctx context.Context, in port.Invocation) (p.Outcome, error) {
	s.mu.Lock()
	r := s.journal.Receipts[in.Task.ID]
	if r == nil {
		s.mu.Unlock()
		return p.Outcome{}, p.ErrNotFound
	}
	copy := *r
	active := s.active[in.Task.ID] != nil
	ss := s.journal.Sessions[copy.Session]
	validWorkspace := ss != nil && ss.Workspace == in.Workspace
	s.mu.Unlock()
	if !validWorkspace || copy.Attempt != in.Task.Attempt || copy.Fingerprint != p.Fingerprint(in.Task.Request) {
		return p.Outcome{}, p.ErrForbidden
	}
	if active {
		return p.Outcome{}, p.ErrConflict
	}
	if !copy.State.Terminal() && copy.Phase == "preparing" {
		// Preparing is committed before thread creation/history injection, and
		// replaced durably before turn/start. It proves no new project input was
		// submitted, even if a metadata/history RPC response was lost.
		out := p.Outcome{State: p.Failed, Result: p.Result{ErrorCode: "codex_preparation_interrupted_no_new_input"}}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.active[in.Task.ID] != nil {
			return p.Outcome{}, p.ErrConflict
		}
		r = s.journal.Receipts[in.Task.ID]
		if r.State.Terminal() {
			return p.Outcome{State: r.State, Result: r.Result}, nil
		}
		if r.Phase != "preparing" {
			return p.Outcome{}, p.ErrConflict
		}
		r.State, r.Result = out.State, out.Result
		session := s.journal.Sessions[r.Session]
		session.State = "preparation_failed"
		if session.ToolRefreshPending && session.ToolRefreshSource != "" {
			// No turn/start was admitted. Restore the untouched original thread;
			// the next NEW user input may refresh tools from that full history.
			// Never retry the failed engineering input or import into the unknown
			// replacement thread, and do not require a memory-dropping reset.
			session.Thread = session.ToolRefreshSource
			session.Tools = ""
			session.ToolRefreshPending = false
			session.State = "ready"
		}
		if s.save() != nil {
			return p.Outcome{}, p.ErrUnavailable
		}
		return out, nil
	}
	return s.reconcile(ctx, copy)
}

var _ port.Reconciler = (*Provider)(nil)
