package sqlstore

import (
	"context"
	"encoding/json"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (s *Store) ListTasks(ctx context.Context, r p.Request) ([]p.Task, error) {
	key := p.Key(r.Target.Node, r.Target.Provider, r.Session)
	rows, e := s.db.QueryContext(ctx, "SELECT data FROM hb_tasks WHERE owner=$1 AND session_key=$2 ORDER BY ordinal DESC LIMIT 200", r.Origin.Frontend, key)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []p.Task
	for rows.Next() {
		t, e := taskRow(rows)
		if e != nil {
			return nil, e
		}
		if t.Request.Origin == r.Origin && t.Request.Target == r.Target && t.Request.Workspace == r.Workspace && t.Request.Session == r.Session {
			out = append(out, t)
		}
	}
	return out, rows.Err()
}
func (s *Store) SessionBusy(ctx context.Context, r p.Request) (bool, error) {
	key := p.Key(r.Target.Node, r.Target.Provider, r.Session)
	var n int
	e := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_tasks WHERE session_key=$1 AND state NOT IN ('succeeded','failed','cancelled')", key).Scan(&n)
	return n > 0, e
}

func (s *Store) ListTaskPage(ctx context.Context, r p.Request, after, until int64) (p.TaskPage, error) {
	page := p.TaskPage{Version: p.AgentVersion, Tasks: []p.Task{}, Next: after, Until: until}
	if after < 0 || until < 0 || until > 0 && after > until {
		return page, p.ErrInvalid
	}
	key := p.Key(r.Target.Node, r.Target.Provider, r.Session)
	if until == 0 {
		if after != 0 {
			return page, p.ErrInvalid
		}
		if e := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(ordinal),0) FROM hb_tasks WHERE owner=$1 AND session_key=$2", r.Origin.Frontend, key).Scan(&page.Until); e != nil {
			return page, e
		}
	}
	rows, e := s.db.QueryContext(ctx, "SELECT data FROM hb_tasks WHERE owner=$1 AND session_key=$2 AND ordinal>$3 AND ordinal<=$4 ORDER BY ordinal ASC LIMIT 16", r.Origin.Frontend, key, after, page.Until)
	if e != nil {
		return page, e
	}
	defer rows.Close()
	bytes := 0
	full := false
	for rows.Next() {
		t, e := taskRow(rows)
		if e != nil {
			return page, e
		}
		if t.Request.Origin == r.Origin && t.Request.Target == r.Target && t.Request.Workspace == r.Workspace && t.Request.Session == r.Session {
			encoded, e := json.Marshal(t)
			if e != nil || len(encoded) > p.MaxPayload*3 {
				return page, p.ErrInvalid
			}
			if bytes+len(encoded) > p.MaxPayload*3 {
				full = true
				break
			}
			bytes += len(encoded)
			page.Tasks = append(page.Tasks, t)
		}
		page.Next = t.Order
	}
	if e = rows.Err(); e != nil {
		return page, e
	}
	rows.Close()
	if !full {
		var remaining bool
		e = s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_tasks WHERE owner=$1 AND session_key=$2 AND ordinal>$3 AND ordinal<=$4)", r.Origin.Frontend, key, page.Next, page.Until).Scan(&remaining)
		if e != nil {
			return page, e
		}
		page.Complete = !remaining
	}
	return page, nil
}
