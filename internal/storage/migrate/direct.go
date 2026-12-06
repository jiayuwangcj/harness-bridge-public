// Package migrate moves a quiescent standalone control database to an empty
// PostgreSQL Hub. Native execution journals stay on their original nodes.
package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type table struct {
	name    string
	columns []string
}

var tables = []table{
	{"hb_nodes", []string{"id", "epoch", "incarnation", "seen", "data"}},
	{"hb_pools", []string{"id", "capacity"}},
	{"hb_node_scan", []string{"node_id", "cursor"}},
	{"hb_sessions", []string{"id", "workspace_resource"}},
	{"hb_tasks", []string{"id", "attempt", "owner", "submitter", "request_key", "fingerprint", "ordinal", "node_id", "state", "session_key", "event_seq", "data"}},
	{"hb_claims", []string{"task_id", "pool_id", "units"}},
	{"hb_events", []string{"task_id", "sequence", "fingerprint", "data"}},
	{"hb_controls", []string{"task_id", "id", "fingerprint", "status", "data"}},
	{"hb_deliveries", []string{"id", "task_id", "owner", "frontend", "ordinal", "acked", "data"}},
}

type Report struct {
	Tables  map[string]int `json:"tables"`
	Applied bool           `json:"applied"`
}

// Destination schema must already be the current empty Hub schema. Source is
// opened read-only by the operator after stopping all ingress and executors.
func DirectToHub(ctx context.Context, source, destination *sql.DB) (Report, error) {
	r := Report{Tables: map[string]int{}}
	var active, pending, version int
	if source.QueryRowContext(ctx, "SELECT MAX(version) FROM hb_schema").Scan(&version) != nil || version != 1 {
		return r, p.ErrUnsupported
	}
	if source.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_tasks WHERE state NOT IN ('succeeded','failed','cancelled')").Scan(&active) != nil || source.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_deliveries WHERE acked=0").Scan(&pending) != nil {
		return r, p.ErrUnavailable
	}
	if active != 0 || pending != 0 {
		return r, p.ErrConflict
	}
	tx, e := destination.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if e != nil {
		return r, p.ErrUnavailable
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(684206171)"); e != nil {
		return r, p.ErrUnavailable
	}
	if tx.QueryRowContext(ctx, "SELECT MAX(version) FROM hb_schema").Scan(&version) != nil || version != 1 {
		return r, p.ErrUnsupported
	}
	for _, t := range tables {
		var n int
		if tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+t.name).Scan(&n) != nil {
			return r, p.ErrUnavailable
		}
		if n != 0 {
			return r, p.ErrConflict
		}
	}
	for _, t := range tables {
		rows, e := source.QueryContext(ctx, "SELECT "+strings.Join(t.columns, ",")+" FROM "+t.name)
		if e != nil {
			return r, p.ErrUnavailable
		}
		var placeholders []string
		for i := range t.columns {
			placeholders = append(placeholders, fmt.Sprintf("$%d", i+1))
		}
		for rows.Next() {
			values := make([]any, len(t.columns))
			pointers := make([]any, len(values))
			for i := range values {
				pointers[i] = &values[i]
			}
			if rows.Scan(pointers...) != nil {
				rows.Close()
				return r, p.ErrUnavailable
			}
			if _, e = tx.ExecContext(ctx, "INSERT INTO "+t.name+"("+strings.Join(t.columns, ",")+") VALUES("+strings.Join(placeholders, ",")+")", values...); e != nil {
				rows.Close()
				return r, p.ErrUnavailable
			}
			r.Tables[t.name]++
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return r, p.ErrUnavailable
		}
	}
	var revision int64
	if source.QueryRowContext(ctx, "SELECT revision FROM hb_clock WHERE id=1").Scan(&revision) != nil {
		return r, p.ErrUnavailable
	}
	if _, e = tx.ExecContext(ctx, "UPDATE hb_clock SET revision=$1 WHERE id=1", revision); e != nil {
		return r, p.ErrUnavailable
	}
	if e = tx.Commit(); e != nil {
		return r, p.ErrUnavailable
	}
	r.Applied = true
	return r, nil
}
