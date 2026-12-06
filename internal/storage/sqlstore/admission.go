package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// Limits include queued, running and uncertain work. Unknown tasks retain their
// reservation until native reconciliation proves an outcome. Zero uses defaults.
type QueueLimits struct {
	Total   int `json:"total,omitempty"`
	Node    int `json:"node,omitempty"`
	Session int `json:"session,omitempty"`
}

func (l QueueLimits) Validate() error {
	for _, v := range []int{l.Total, l.Node, l.Session} {
		if v < 0 || v > 100000 {
			return p.ErrInvalid
		}
	}
	return nil
}
func (l QueueLimits) defaults() QueueLimits {
	if l.Total == 0 {
		l.Total = 2048
	}
	if l.Node == 0 {
		l.Node = 256
	}
	if l.Session == 0 {
		l.Session = 32
	}
	return l
}
func (s *Store) admit(ctx context.Context, tx *sql.Tx, node, session string) error {
	// The caller holds hb_clock's transaction lock. Admission and insert are atomic
	// across frontends and processes, including direct SQLite deployments.
	checks := []struct {
		scope, where string
		args         []any
		limit        int
	}{
		{"total", "", nil, s.limits.Total},
		{"node", " AND node_id=$1", []any{node}, s.limits.Node},
	}
	if session != "" {
		checks = append(checks, struct {
			scope, where string
			args         []any
			limit        int
		}{"session", " AND session_key=$1", []any{session}, s.limits.Session})
	}
	for _, c := range checks {
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_tasks WHERE state NOT IN ('succeeded','failed','cancelled')"+c.where, c.args...).Scan(&count); err != nil {
			return err
		}
		if count >= c.limit {
			return fmt.Errorf("%w: %s", p.ErrQueueFull, c.scope)
		}
	}
	return nil
}
