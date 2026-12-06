// Package sqlstore implements atomic control operations on PostgreSQL or local
// SQLite. A short coordinator-row write serializes admission/state transitions.
// It is never held while executing, sending network traffic or delivering output.
package sqlstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"sort"
	"strings"
	"time"
)

//go:embed schema.sql
var schema string

type Store struct {
	db     *sql.DB
	limits QueueLimits
}

var _ port.Repository = (*Store)(nil)

func New(ctx context.Context, db *sql.DB, options ...QueueLimits) (*Store, error) {
	limits := QueueLimits{}
	if len(options) > 1 {
		return nil, p.ErrInvalid
	}
	if len(options) == 1 {
		limits = options[0]
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	limits = limits.defaults()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS hb_schema (version INTEGER PRIMARY KEY)"); err != nil {
		return nil, err
	}
	var previous sql.NullInt64
	if err = tx.QueryRowContext(ctx, "SELECT MAX(version) FROM hb_schema").Scan(&previous); err != nil {
		return nil, err
	}
	if previous.Valid && previous.Int64 != 1 {
		return nil, fmt.Errorf("%w: schema version", p.ErrUnsupported)
	}
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return nil, fmt.Errorf("migrate control schema: %w", err)
	}
	var version int
	if err := tx.QueryRowContext(ctx, "SELECT MAX(version) FROM hb_schema").Scan(&version); err != nil {
		return nil, err
	}
	if version != 1 {
		return nil, fmt.Errorf("%w: schema version", p.ErrUnsupported)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Store{db: db, limits: limits}, nil
}
func (s *Store) Close() error { return s.db.Close() }
func (s *Store) transaction(ctx context.Context, fn func(*sql.Tx, int64) error) (result error) {
	defer func() {
		// database/sql may finish cancellation rollback before Commit and return
		// ErrTxDone. Preserve cancellation for graceful direct-node shutdown.
		if ctx.Err() != nil && errors.Is(result, sql.ErrTxDone) {
			result = ctx.Err()
		}
	}()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var order int64
	if err = tx.QueryRowContext(ctx, "UPDATE hb_clock SET revision=revision+1 WHERE id=1 RETURNING revision").Scan(&order); err != nil {
		return err
	}
	if err = fn(tx, order); err != nil {
		return err
	}
	return tx.Commit()
}

// Queries must not allocate admission sequence numbers or turn an idle node's
// control/assignment polling into disk writes. Keep epoch and rows in one view.
func (s *Store) readTransaction(ctx context.Context, fn func(*sql.Tx, int64) error) (result error) {
	defer func() {
		if ctx.Err() != nil && errors.Is(result, sql.ErrTxDone) {
			result = ctx.Err()
		}
	}()
	tx, e := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if e = fn(tx, 0); e != nil {
		return e
	}
	return tx.Commit()
}
func encode(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

type scanner interface{ Scan(...any) error }

func taskRow(row scanner) (p.Task, error) {
	var raw string
	var task p.Task
	if err := row.Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return task, p.ErrNotFound
		}
		return task, err
	}
	err := json.Unmarshal([]byte(raw), &task)
	return task, err
}
func getTask(ctx context.Context, tx *sql.Tx, id string) (p.Task, error) {
	return taskRow(tx.QueryRowContext(ctx, "SELECT data FROM hb_tasks WHERE id=$1", id))
}
func putTask(ctx context.Context, tx *sql.Tx, t p.Task) error {
	_, err := tx.ExecContext(ctx, "UPDATE hb_tasks SET state=$2,event_seq=$3,data=$4 WHERE id=$1", t.ID, string(t.State), t.Sequence, encode(t))
	return err
}
func getNode(ctx context.Context, tx *sql.Tx, id string) (p.Node, error) {
	var n p.Node
	var raw string
	err := tx.QueryRowContext(ctx, "SELECT data FROM hb_nodes WHERE id=$1", id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return n, p.ErrNotFound
	}
	if err != nil {
		return n, err
	}
	err = json.Unmarshal([]byte(raw), &n)
	return n, err
}
func tasks(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]p.Task, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []p.Task{}
	for rows.Next() {
		t, err := taskRow(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}
func pool(ctx context.Context, tx *sql.Tx, id string, capacity int64) error {
	if _, err := tx.ExecContext(ctx, "INSERT INTO hb_pools(id,capacity) VALUES($1,$2) ON CONFLICT DO NOTHING", id, capacity); err != nil {
		return err
	}
	var actual int64
	if err := tx.QueryRowContext(ctx, "SELECT capacity FROM hb_pools WHERE id=$1", id).Scan(&actual); err != nil {
		return err
	}
	if actual != capacity {
		return fmt.Errorf("%w: immutable resource capacity", p.ErrConflict)
	}
	return nil
}
func nodeSlot(id string) string      { return "hb:node:" + p.Key(id) }
func workspaceSlot(id string) string { return "hb:workspace:" + p.Key(id) }

func (s *Store) Register(ctx context.Context, n p.Node) (p.Node, error) {
	if err := n.Validate(); err != nil {
		return n, err
	}
	err := s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		old, err := getNode(ctx, tx, n.ID)
		if err != nil && !errors.Is(err, p.ErrNotFound) {
			return err
		}
		n.Epoch = old.Epoch + 1
		n.Seen = time.Now().UTC()
		active, err := tasks(ctx, tx, "SELECT data FROM hb_tasks WHERE node_id=$1 AND state NOT IN ('queued','succeeded','failed','cancelled')", n.ID)
		if err != nil {
			return err
		}
		if len(active) > 0 {
			a, b := old, n
			a.Epoch = 0
			b.Epoch = 0
			a.Seen = time.Time{}
			b.Seen = time.Time{}
			a.Incarnation = ""
			b.Incarnation = ""
			if p.Fingerprint(a) != p.Fingerprint(b) {
				return fmt.Errorf("%w: node configuration changed with active claims", p.ErrConflict)
			}
		}
		if old.Incarnation != "" && old.Incarnation != n.Incarnation {
			for _, t := range active {
				t.State = p.Unknown
				t.Result = &p.Result{ErrorCode: "journal_identity_changed"}
				if err := putTask(ctx, tx, t); err != nil {
					return err
				}
			}
		}
		// Node concurrency is administrator configuration. A changed descriptor
		// is already rejected above while any execution/unknown claim exists.
		// Resize only this node's pool atomically with its new registration;
		// account and user resource capacities remain immutable.
		if _, err := tx.ExecContext(ctx, "INSERT INTO hb_pools(id,capacity) VALUES($1,$2) ON CONFLICT(id) DO UPDATE SET capacity=excluded.capacity", nodeSlot(n.ID), n.Slots); err != nil {
			return err
		}
		for _, w := range n.Workspaces {
			if err := pool(ctx, tx, workspaceSlot(w.Resource), 1); err != nil {
				return err
			}
		}
		for _, r := range n.Pools {
			if err := pool(ctx, tx, r.ID, r.Capacity); err != nil {
				return err
			}
		}
		if err := refreshQueuedClaims(ctx, tx, n); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO hb_nodes(id,epoch,incarnation,seen,data) VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO UPDATE SET epoch=$2,incarnation=$3,seen=$4,data=$5", n.ID, n.Epoch, n.Incarnation, n.Seen.Format(time.RFC3339Nano), encode(n))
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO hb_node_scan(node_id,cursor) VALUES($1,0) ON CONFLICT DO NOTHING", n.ID)
		return err
	})
	return n, err
}

// Queued work has no execution intent or reservations yet. Refresh only its
// workspace and account guards when administrator configuration changes. Keep
// node/session identity and never rewrite a dispatched attempt or user request.
func refreshQueuedClaims(ctx context.Context, tx *sql.Tx, n p.Node) error {
	queued, err := tasks(ctx, tx, "SELECT data FROM hb_tasks WHERE node_id=$1 AND state='queued'", n.ID)
	if err != nil {
		return err
	}
	for _, task := range queued {
		workspace, ok := n.Workspace(task.Request.Workspace, task.Request.WorkspacePath)
		if !ok {
			return fmt.Errorf("%w: queued workspace no longer configured", p.ErrConflict)
		}
		claims := make([]p.Resource, 0, len(task.Claims)+1)
		for _, claim := range task.Claims {
			if strings.HasPrefix(claim.ID, "hb:") && !strings.HasPrefix(claim.ID, "hb:workspace:") {
				claims = append(claims, claim)
			}
		}
		workspaceClaims := n.WorkspaceClaims(workspace)
		for _, claim := range workspaceClaims {
			if err := pool(ctx, tx, claim.ID, 1); err != nil {
				return err
			}
		}
		claims = append(claims, workspaceClaims...)
		capability, ok := n.Capability(task.Request.Target)
		if !ok {
			return p.ErrUnsupported
		}
		budget, err := p.Budget(n, capability, task.Request.Resources)
		if err != nil {
			return err
		}
		claims = append(claims, budget...)
		sort.Slice(claims, func(i, j int) bool { return claims[i].ID < claims[j].ID })
		if p.Fingerprint(claims) == p.Fingerprint(task.Claims) {
			continue
		}
		task.Claims = claims
		if err := putTask(ctx, tx, task); err != nil {
			return err
		}
	}
	return nil
}
func epoch(ctx context.Context, tx *sql.Tx, node string, generation int64) (p.Node, error) {
	n, err := getNode(ctx, tx, node)
	if err != nil {
		return n, err
	}
	if n.Epoch != generation {
		return n, p.ErrStale
	}
	return n, nil
}
func (s *Store) Heartbeat(ctx context.Context, id string, generation int64) error {
	return s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		n, err := epoch(ctx, tx, id, generation)
		if err != nil {
			return err
		}
		n.Seen = time.Now().UTC()
		_, err = tx.ExecContext(ctx, "UPDATE hb_nodes SET seen=$2,data=$3 WHERE id=$1", id, n.Seen.Format(time.RFC3339Nano), encode(n))
		return err
	})
}
func (s *Store) Nodes(ctx context.Context) ([]p.Node, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT data FROM hb_nodes ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []p.Node{}
	for rows.Next() {
		var raw string
		var n p.Node
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &n); err != nil {
			return nil, err
		}
		result = append(result, n)
	}
	return result, rows.Err()
}

func (s *Store) Submit(ctx context.Context, who p.Principal, r p.Request) (p.Task, error) {
	var result p.Task
	if err := r.Validate(); err != nil {
		return result, err
	}
	err := s.transaction(ctx, func(tx *sql.Tx, order int64) error {
		requestKey := p.Key(who.ID, encode(r.Origin), r.RequestID)
		var raw, fingerprint string
		err := tx.QueryRowContext(ctx, "SELECT data,fingerprint FROM hb_tasks WHERE request_key=$1", requestKey).Scan(&raw, &fingerprint)
		if err == nil {
			if fingerprint != p.Fingerprint(r) {
				return p.ErrConflict
			}
			return json.Unmarshal([]byte(raw), &result)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		n, err := getNode(ctx, tx, r.Target.Node)
		if err != nil {
			return err
		}
		capability, ok := n.Capability(r.Target)
		if !ok {
			return p.ErrUnsupported
		}
		claims := []p.Resource{{ID: nodeSlot(n.ID), Units: 1}}
		w, found := n.Workspace(r.Workspace, r.WorkspacePath)
		if !found {
			return p.ErrForbidden
		}
		if capability.RequiresWorkspacePath && (r.WorkspacePath == "" || w.Path == "") {
			return p.ErrInvalid
		}
		workspaceClaims := n.WorkspaceClaims(w)
		for _, claim := range workspaceClaims {
			if err := pool(ctx, tx, claim.ID, 1); err != nil {
				return err
			}
		}
		claims = append(claims, workspaceClaims...)
		sessionKey := ""
		if r.Session != "" {
			sessionKey = p.Key(n.ID, r.Target.Provider, r.Session)
			resource := w.Resource
			if _, err := tx.ExecContext(ctx, "INSERT INTO hb_sessions(id,workspace_resource) VALUES($1,$2) ON CONFLICT DO NOTHING", sessionKey, resource); err != nil {
				return err
			}
			var bound string
			if err := tx.QueryRowContext(ctx, "SELECT workspace_resource FROM hb_sessions WHERE id=$1", sessionKey).Scan(&bound); err != nil {
				return err
			}
			if bound != resource {
				return fmt.Errorf("%w: session workspace is immutable", p.ErrConflict)
			}
			id := "hb:session:" + sessionKey
			if err := pool(ctx, tx, id, 1); err != nil {
				return err
			}
			claims = append(claims, p.Resource{ID: id, Units: 1})
		}
		budget, err := p.Budget(n, capability, r.Resources)
		if err != nil {
			return err
		}
		claims = append(claims, budget...)
		owner := who.ID
		depth := 0
		if r.Parent != "" {
			parent, err := getTask(ctx, tx, r.Parent)
			if err != nil {
				return err
			}
			activeParent := parent.State == p.Dispatching || parent.State == p.Accepted || parent.State == p.Running
			if who.Role != "node" || who.ID != parent.Request.Target.Node || !activeParent || r.Origin != parent.Request.Origin {
				return p.ErrForbidden
			}
			owner = parent.Owner
			depth = parent.Depth + 1
			if depth > 4 {
				return p.ErrForbidden
			}
			ancestor := parent
			ancestorUnits := map[string]int64{}
			for {
				ancestorNode, err := getNode(ctx, tx, ancestor.Request.Target.Node)
				if err != nil {
					return err
				}
				ancestorWorkspace, ok := ancestorNode.Workspace(ancestor.Request.Workspace, ancestor.Request.WorkspacePath)
				if !ok {
					return p.ErrConflict
				}
				if p.WorkspaceGuardsOverlap(n.WorkspaceGuards(w), ancestorNode.WorkspaceGuards(ancestorWorkspace)) {
					return fmt.Errorf("%w: delegation would wait on an ancestor workspace", p.ErrConflict)
				}
				for _, a := range ancestor.Claims {
					ancestorUnits[a.ID] += a.Units
					for _, c := range claims {
						if a.ID == c.ID {
							var capacity int64
							if err := tx.QueryRowContext(ctx, "SELECT capacity FROM hb_pools WHERE id=$1", a.ID).Scan(&capacity); err != nil {
								return err
							}
							if ancestorUnits[a.ID]+c.Units > capacity {
								return fmt.Errorf("%w: delegation would wait on an ancestor", p.ErrConflict)
							}
						}
					}
				}
				if ancestor.Request.Parent == "" {
					break
				}
				ancestor, err = getTask(ctx, tx, ancestor.Request.Parent)
				if err != nil {
					return err
				}
			}
		} else if who.Role == "node" {
			return p.ErrForbidden
		}
		if err := s.admit(ctx, tx, n.ID, sessionKey); err != nil {
			return err
		}
		sort.Slice(claims, func(i, j int) bool { return claims[i].ID < claims[j].ID })
		result = p.Task{ID: p.ID(), Attempt: p.ID(), Owner: owner, Submitter: who.ID, Order: order, Request: r, Claims: claims, SessionKey: sessionKey, Depth: depth, State: p.Queued, Created: time.Now().UTC()}
		_, err = tx.ExecContext(ctx, "INSERT INTO hb_tasks(id,attempt,owner,submitter,request_key,fingerprint,ordinal,node_id,state,session_key,event_seq,data) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,0,$11)", result.ID, result.Attempt, owner, who.ID, requestKey, p.Fingerprint(r), order, n.ID, string(result.State), sessionKey, encode(result))
		return err
	})
	return result, err
}
func (s *Store) Get(ctx context.Context, id string) (p.Task, error) {
	return taskRow(s.db.QueryRowContext(ctx, "SELECT data FROM hb_tasks WHERE id=$1", id))
}

func (s *Store) Claim(ctx context.Context, id string, generation int64) (*p.Task, error) {
	var result *p.Task
	var waiting int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM hb_tasks WHERE node_id=$1 AND state='queued'", id).Scan(&waiting); err != nil {
		return nil, err
	}
	if waiting == 0 {
		err := s.readTransaction(ctx, func(tx *sql.Tx, _ int64) error {
			n, e := epoch(ctx, tx, id, generation)
			if e != nil {
				return e
			}
			if time.Since(n.Seen) > 30*time.Second {
				return p.ErrUnavailable
			}
			return nil
		})
		return nil, err
	}
	err := s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		n, err := epoch(ctx, tx, id, generation)
		if err != nil {
			return err
		}
		if time.Since(n.Seen) > 30*time.Second {
			return p.ErrUnavailable
		}
		var cursor int64
		if err := tx.QueryRowContext(ctx, "SELECT cursor FROM hb_node_scan WHERE node_id=$1", id).Scan(&cursor); err != nil {
			return err
		}
		const pendingQuery = `SELECT t.data FROM hb_tasks t WHERE t.node_id=$1 AND t.state='queued' AND t.ordinal>$2
AND (t.session_key='' OR NOT EXISTS (SELECT 1 FROM hb_tasks older WHERE older.session_key=t.session_key
AND older.ordinal<t.ordinal AND older.state NOT IN ('succeeded','failed','cancelled')))
ORDER BY t.ordinal LIMIT 128`
		pending, err := tasks(ctx, tx, pendingQuery, id, cursor)
		if err != nil {
			return err
		}
		if len(pending) == 0 && cursor != 0 {
			cursor = 0
			pending, err = tasks(ctx, tx, pendingQuery, id, cursor)
			if err != nil {
				return err
			}
		}
		if len(pending) == 0 {
			_, err := tx.ExecContext(ctx, "UPDATE hb_node_scan SET cursor=0 WHERE node_id=$1", id)
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT p.id,p.capacity,COALESCE(SUM(c.units),0)
FROM hb_pools p LEFT JOIN hb_claims c ON c.pool_id=p.id GROUP BY p.id,p.capacity`)
		if err != nil {
			return err
		}
		remaining := map[string]int64{}
		for rows.Next() {
			var key string
			var capacity, used int64
			if err := rows.Scan(&key, &capacity, &used); err != nil {
				rows.Close()
				return err
			}
			remaining[key] = capacity - used
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		// Compare physical resource-relative paths in the same admission
		// transaction as capacity claims. Unknown executions retain protection;
		// sibling directories can run together, including across workers.
		active, err := tasks(ctx, tx, "SELECT data FROM hb_tasks WHERE state NOT IN ('queued','succeeded','failed','cancelled')")
		if err != nil {
			return err
		}
		nodes := map[string]p.Node{n.ID: n}
		var guards [][]p.WorkspaceGuard
		for _, task := range active {
			other, ok := nodes[task.Request.Target.Node]
			if !ok {
				other, err = getNode(ctx, tx, task.Request.Target.Node)
				if err != nil {
					return err
				}
				nodes[other.ID] = other
			}
			workspace, ok := other.Workspace(task.Request.Workspace, task.Request.WorkspacePath)
			if !ok {
				return p.ErrConflict
			}
			guards = append(guards, other.WorkspaceGuards(workspace))
		}
		for _, t := range pending {
			cursor = t.Order
			available := true
			for _, c := range t.Claims {
				if c.Units > remaining[c.ID] {
					available = false
					break
				}
			}
			if !available {
				continue
			}
			workspace, ok := n.Workspace(t.Request.Workspace, t.Request.WorkspacePath)
			if !ok {
				return p.ErrForbidden
			}
			candidate := n.WorkspaceGuards(workspace)
			for _, existing := range guards {
				if p.WorkspaceGuardsOverlap(candidate, existing) {
					available = false
					break
				}
			}
			if !available {
				continue
			}
			for _, c := range t.Claims {
				if _, err := tx.ExecContext(ctx, "INSERT INTO hb_claims(task_id,pool_id,units) VALUES($1,$2,$3)", t.ID, c.ID, c.Units); err != nil {
					return err
				}
			}
			t.State = p.Dispatching
			if err := putTask(ctx, tx, t); err != nil {
				return err
			}
			result = &t
			_, err := tx.ExecContext(ctx, "UPDATE hb_node_scan SET cursor=$2 WHERE node_id=$1", id, cursor)
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE hb_node_scan SET cursor=$2 WHERE node_id=$1", id, cursor)
		return err
	})
	return result, err
}
func (s *Store) Assignments(ctx context.Context, id string, generation int64) ([]p.Task, error) {
	var result []p.Task
	err := s.readTransaction(ctx, func(tx *sql.Tx, _ int64) error {
		if _, err := epoch(ctx, tx, id, generation); err != nil {
			return err
		}
		var err error
		result, err = tasks(ctx, tx, "SELECT data FROM hb_tasks WHERE node_id=$1 AND state='dispatching' ORDER BY ordinal", id)
		return err
	})
	return result, err
}

var transitions = map[p.State]map[p.State]bool{
	p.Dispatching: {p.Accepted: true, p.Running: true, p.Cancelled: true, p.Unknown: true, p.Failed: true},
	p.Accepted:    {p.Running: true, p.Cancelled: true, p.Unknown: true, p.Failed: true},
	p.Running:     {p.Running: true, p.Succeeded: true, p.Failed: true, p.Cancelled: true, p.Unknown: true},
	p.Unknown:     {p.Unknown: true, p.Succeeded: true, p.Failed: true, p.Cancelled: true},
}

func finish(ctx context.Context, tx *sql.Tx, t p.Task) error {
	if !t.State.Terminal() {
		return nil
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM hb_claims WHERE task_id=$1", t.ID); err != nil {
		return err
	}
	d := p.Delivery{ID: p.Key(t.ID, "result"), Order: t.Order, TaskID: t.ID, Origin: t.Request.Origin, State: t.State, Result: t.Result}
	_, err := tx.ExecContext(ctx, "INSERT INTO hb_deliveries(id,task_id,owner,frontend,ordinal,data) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING", d.ID, t.ID, t.Owner, t.Request.Origin.Frontend, t.Order, encode(d))
	return err
}
func (s *Store) Record(ctx context.Context, node string, generation int64, event p.Event) error {
	if event.Sequence < 1 || len(encode(event)) > p.MaxPayload {
		return p.ErrInvalid
	}
	return s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		if _, err := epoch(ctx, tx, node, generation); err != nil {
			return err
		}
		t, err := getTask(ctx, tx, event.TaskID)
		if err != nil {
			return err
		}
		if t.Request.Target.Node != node || t.Attempt != event.Attempt {
			return p.ErrForbidden
		}
		if event.Sequence <= t.Sequence {
			var fingerprint string
			if err := tx.QueryRowContext(ctx, "SELECT fingerprint FROM hb_events WHERE task_id=$1 AND sequence=$2", t.ID, event.Sequence).Scan(&fingerprint); err != nil {
				return err
			}
			if fingerprint != p.Fingerprint(event) {
				return p.ErrConflict
			}
			return nil
		}
		if event.Sequence != t.Sequence+1 {
			return p.ErrConflict
		}
		if !transitions[t.State][event.State] {
			return p.ErrConflict
		}
		if event.State.Terminal() && event.Result == nil {
			return p.ErrInvalid
		}
		t.State = event.State
		t.Sequence = event.Sequence
		t.Result = event.Result
		if _, err := tx.ExecContext(ctx, "INSERT INTO hb_events(task_id,sequence,fingerprint,data) VALUES($1,$2,$3,$4)", t.ID, event.Sequence, p.Fingerprint(event), encode(event)); err != nil {
			return err
		}
		if err := putTask(ctx, tx, t); err != nil {
			return err
		}
		return finish(ctx, tx, t)
	})
}
func (s *Store) Events(ctx context.Context, id string, after int64) ([]p.Event, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT data FROM hb_events WHERE task_id=$1 AND sequence>$2 ORDER BY sequence LIMIT 1000", id, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []p.Event{}
	for rows.Next() {
		var raw string
		var event p.Event
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			return nil, err
		}
		result = append(result, event)
	}
	return result, rows.Err()
}

func (s *Store) QueueControl(ctx context.Context, id string, c p.Control) (p.ControlReceipt, error) {
	var receipt p.ControlReceipt
	if strings.TrimSpace(c.ID) == "" || strings.TrimSpace(c.Kind) == "" || strings.ContainsRune(c.ID, 0) || strings.ContainsRune(c.Kind, 0) || len(c.ID) > 256 || len(c.Kind) > 256 || len(c.Payload) > p.MaxPayload || len(c.Payload) > 0 && !json.Valid(c.Payload) {
		return receipt, p.ErrInvalid
	}
	err := s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		t, err := getTask(ctx, tx, id)
		if err != nil {
			return err
		}
		var raw, fingerprint string
		err = tx.QueryRowContext(ctx, "SELECT data,fingerprint FROM hb_controls WHERE task_id=$1 AND id=$2", id, c.ID).Scan(&raw, &fingerprint)
		if err == nil {
			if fingerprint != p.Fingerprint(c) {
				return p.ErrConflict
			}
			return json.Unmarshal([]byte(raw), &receipt)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if t.State.Terminal() {
			return p.ErrConflict
		}
		n, err := getNode(ctx, tx, t.Request.Target.Node)
		if err != nil {
			return err
		}
		capability, ok := n.Capability(t.Request.Target)
		if !ok {
			return p.ErrUnsupported
		}
		allowed := false
		for _, kind := range capability.Controls {
			if kind == c.Kind {
				allowed = true
			}
		}
		if !allowed {
			return p.ErrUnsupported
		}
		receipt = p.ControlReceipt{Control: c, TaskID: id, Attempt: t.Attempt, Status: "queued"}
		if t.State == p.Queued {
			if c.Kind != "cancel" {
				return p.ErrConflict
			}
			t.State = p.Cancelled
			t.Result = &p.Result{ErrorCode: "cancelled_before_dispatch"}
			receipt.Status = "submitted"
			if err := putTask(ctx, tx, t); err != nil {
				return err
			}
			if err := finish(ctx, tx, t); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO hb_controls(task_id,id,fingerprint,status,data) VALUES($1,$2,$3,$4,$5)", id, c.ID, p.Fingerprint(c), receipt.Status, encode(receipt))
		return err
	})
	return receipt, err
}
func (s *Store) Controls(ctx context.Context, node string, generation int64) ([]p.ControlReceipt, error) {
	result := []p.ControlReceipt{}
	err := s.readTransaction(ctx, func(tx *sql.Tx, _ int64) error {
		if _, err := epoch(ctx, tx, node, generation); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, "SELECT c.data FROM hb_controls c JOIN hb_tasks t ON t.id=c.task_id WHERE t.node_id=$1 AND c.status='queued' AND t.state NOT IN ('succeeded','failed','cancelled') ORDER BY t.ordinal", node)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw string
			var c p.ControlReceipt
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			if err := json.Unmarshal([]byte(raw), &c); err != nil {
				return err
			}
			result = append(result, c)
		}
		return rows.Err()
	})
	return result, err
}
func (s *Store) ControlAck(ctx context.Context, node string, generation int64, c p.ControlReceipt) error {
	return s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		if _, err := epoch(ctx, tx, node, generation); err != nil {
			return err
		}
		t, err := getTask(ctx, tx, c.TaskID)
		if err != nil {
			return err
		}
		if t.Request.Target.Node != node || t.Attempt != c.Attempt {
			return p.ErrForbidden
		}
		if c.Status != "submitted" && c.Status != "rejected" && c.Status != "unknown" {
			return p.ErrInvalid
		}
		var raw string
		if err := tx.QueryRowContext(ctx, "SELECT data FROM hb_controls WHERE task_id=$1 AND id=$2", c.TaskID, c.Control.ID).Scan(&raw); err != nil {
			return err
		}
		var old p.ControlReceipt
		if err := json.Unmarshal([]byte(raw), &old); err != nil {
			return err
		}
		if p.Fingerprint(old.Control) != p.Fingerprint(c.Control) {
			return p.ErrConflict
		}
		if old.Status != "queued" {
			if p.Fingerprint(old) != p.Fingerprint(c) {
				return p.ErrConflict
			}
			return nil
		}
		_, err = tx.ExecContext(ctx, "UPDATE hb_controls SET status=$3,data=$4 WHERE task_id=$1 AND id=$2", c.TaskID, c.Control.ID, c.Status, encode(c))
		return err
	})
}
func (s *Store) Deliveries(ctx context.Context, frontend string) ([]p.Delivery, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT data FROM hb_deliveries WHERE frontend=$1 AND acked=0 ORDER BY ordinal LIMIT 1000", frontend)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []p.Delivery{}
	for rows.Next() {
		var raw string
		var d p.Delivery
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			return nil, err
		}
		result = append(result, d)
	}
	return result, rows.Err()
}
func (s *Store) AckDelivery(ctx context.Context, frontend, id string) error {
	return s.transaction(ctx, func(tx *sql.Tx, _ int64) error {
		result, err := tx.ExecContext(ctx, "UPDATE hb_deliveries SET acked=1 WHERE id=$1 AND frontend=$2", id, frontend)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return p.ErrNotFound
		}
		return nil
	})
}
