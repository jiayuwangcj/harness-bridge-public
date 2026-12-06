package node

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Journal struct {
	db          *sql.DB
	Incarnation string
}

func NewJournal(ctx context.Context, db *sql.DB) (*Journal, error) {
	// The native execution journal has one process owner, including in WAL mode.
	if _, err := db.ExecContext(ctx, "PRAGMA locking_mode=EXCLUSIVE"); err != nil {
		return nil, err
	}
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS node_meta(id TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS node_receipts(id TEXT PRIMARY KEY,attempt TEXT NOT NULL,fingerprint TEXT NOT NULL,state TEXT NOT NULL,sequence BIGINT NOT NULL,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS node_events(task_id TEXT NOT NULL,sequence BIGINT NOT NULL,acked INTEGER NOT NULL DEFAULT 0,data TEXT NOT NULL,PRIMARY KEY(task_id,sequence));
CREATE TABLE IF NOT EXISTS node_controls(task_id TEXT NOT NULL,id TEXT NOT NULL,fingerprint TEXT NOT NULL,status TEXT NOT NULL,acked INTEGER NOT NULL DEFAULT 0,data TEXT NOT NULL,PRIMARY KEY(task_id,id));`)
	if err != nil {
		return nil, err
	}
	if _, err = db.ExecContext(ctx, "INSERT INTO node_meta(id,value) VALUES('incarnation',$1) ON CONFLICT DO NOTHING", p.ID()); err != nil {
		return nil, err
	}
	j := &Journal{db: db}
	if err = db.QueryRowContext(ctx, "SELECT value FROM node_meta WHERE id='incarnation'").Scan(&j.Incarnation); err != nil {
		return nil, err
	}
	return j, nil
}
func marshal(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}
func (j *Journal) transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
func journalTask(ctx context.Context, tx *sql.Tx, id string) (p.Task, error) {
	var t p.Task
	var raw string
	err := tx.QueryRowContext(ctx, "SELECT data FROM node_receipts WHERE id=$1", id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return t, p.ErrNotFound
	}
	if err != nil {
		return t, err
	}
	err = json.Unmarshal([]byte(raw), &t)
	return t, err
}
func (j *Journal) Get(ctx context.Context, id string) (p.Task, error) {
	var task p.Task
	err := j.transaction(ctx, func(tx *sql.Tx) error {
		var err error
		task, err = journalTask(ctx, tx, id)
		return err
	})
	return task, err
}

// Events are retained after acknowledgement. The Running event is the durable
// intent written before entering any provider; adapter-supplied error codes are
// never authority for proving that execution did not start.
func (j *Journal) BeforeDispatch(ctx context.Context, id string) (bool, error) {
	var accepted, running int
	err := j.db.QueryRowContext(ctx, "SELECT COALESCE(SUM(CASE WHEN json_extract(data,'$.state')='accepted' THEN 1 ELSE 0 END),0),COALESCE(SUM(CASE WHEN json_extract(data,'$.state')='running' THEN 1 ELSE 0 END),0) FROM node_events WHERE task_id=?", id).Scan(&accepted, &running)
	return accepted > 0 && running == 0, err
}
func appendEvent(ctx context.Context, tx *sql.Tx, t p.Task, state p.State, result *p.Result) error {
	t.State = state
	t.Result = result
	t.Sequence++
	event := p.Event{TaskID: t.ID, Attempt: t.Attempt, Sequence: t.Sequence, State: state, Result: result}
	if _, err := tx.ExecContext(ctx, "INSERT INTO node_events(task_id,sequence,data) VALUES($1,$2,$3)", t.ID, t.Sequence, marshal(event)); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "UPDATE node_receipts SET state=$2,sequence=$3,data=$4 WHERE id=$1", t.ID, string(state), t.Sequence, marshal(t))
	return err
}
func (j *Journal) Accept(ctx context.Context, t p.Task) (bool, error) {
	return j.AcceptReserved(ctx, t, nil)
}
func (j *Journal) AcceptReserved(ctx context.Context, t p.Task, capacities map[string]int64) (bool, error) {
	return j.acceptReserved(ctx, t, capacities, nil)
}

func (j *Journal) acceptReserved(ctx context.Context, t p.Task, capacities map[string]int64, descriptor *p.Node) (bool, error) {
	fresh := false
	err := j.transaction(ctx, func(tx *sql.Tx) error {
		var fingerprint string
		err := tx.QueryRowContext(ctx, "SELECT fingerprint FROM node_receipts WHERE id=$1", t.ID).Scan(&fingerprint)
		identity := p.Fingerprint(struct {
			ID, Attempt string
			Request     p.Request
		}{t.ID, t.Attempt, t.Request})
		if err == nil {
			if fingerprint != identity {
				return p.ErrConflict
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if capacities != nil {
			rows, err := tx.QueryContext(ctx, "SELECT data FROM node_receipts WHERE state IN ('accepted','running','unknown')")
			if err != nil {
				return err
			}
			used := map[string]int64{}
			for rows.Next() {
				var raw string
				var old p.Task
				if err := rows.Scan(&raw); err != nil {
					rows.Close()
					return err
				}
				if err := json.Unmarshal([]byte(raw), &old); err != nil {
					rows.Close()
					return err
				}
				if descriptor != nil {
					selected, ok := descriptor.Workspace(t.Request.Workspace, t.Request.WorkspacePath)
					previous, oldOK := descriptor.Workspace(old.Request.Workspace, old.Request.WorkspacePath)
					if !ok || !oldOK || p.WorkspaceGuardsOverlap(descriptor.WorkspaceGuards(selected), descriptor.WorkspaceGuards(previous)) {
						rows.Close()
						return p.ErrConflict
					}
				}
				for _, claim := range old.Claims {
					used[claim.ID] += claim.Units
				}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return err
			}
			for _, claim := range t.Claims {
				capacity, ok := capacities[claim.ID]
				if !ok || claim.Units < 1 {
					return p.ErrForbidden
				}
				if claim.Units > capacity-used[claim.ID] {
					return p.ErrConflict
				}
			}
		}
		t.Sequence = 0
		t.State = p.Accepted
		t.Result = nil
		if _, err = tx.ExecContext(ctx, "INSERT INTO node_receipts(id,attempt,fingerprint,state,sequence,data) VALUES($1,$2,$3,$4,0,$5)", t.ID, t.Attempt, identity, string(t.State), marshal(t)); err != nil {
			return err
		}
		fresh = true
		return appendEvent(ctx, tx, t, p.Accepted, nil)
	})
	return fresh, err
}
func (j *Journal) Append(ctx context.Context, id string, state p.State, result *p.Result) error {
	return j.transaction(ctx, func(tx *sql.Tx) error {
		t, err := journalTask(ctx, tx, id)
		if err != nil {
			return err
		}
		if t.State.Terminal() {
			return p.ErrConflict
		}
		return appendEvent(ctx, tx, t, state, result)
	})
}
func (j *Journal) Recover(ctx context.Context) error {
	return j.transaction(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, "SELECT data FROM node_receipts WHERE state IN ('accepted','running')")
		if err != nil {
			return err
		}
		var tasks []p.Task
		for rows.Next() {
			var raw string
			var t p.Task
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal([]byte(raw), &t); err != nil {
				rows.Close()
				return err
			}
			tasks = append(tasks, t)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, t := range tasks {
			code := "node_restarted_requires_reconciliation"
			if t.State == p.Accepted {
				code = "node_restarted_before_native_dispatch"
			}
			if err := appendEvent(ctx, tx, t, p.Unknown, &p.Result{ErrorCode: code}); err != nil {
				return err
			}
		}
		rows, err = tx.QueryContext(ctx, "SELECT data FROM node_controls WHERE status='pending'")
		if err != nil {
			return err
		}
		var controls []p.ControlReceipt
		for rows.Next() {
			var raw string
			var c p.ControlReceipt
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			if err := json.Unmarshal([]byte(raw), &c); err != nil {
				rows.Close()
				return err
			}
			controls = append(controls, c)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, c := range controls {
			c.Status = "unknown"
			c.ErrorCode = "node_restarted"
			if _, err := tx.ExecContext(ctx, "UPDATE node_controls SET status=$3,data=$4 WHERE task_id=$1 AND id=$2", c.TaskID, c.Control.ID, c.Status, marshal(c)); err != nil {
				return err
			}
		}
		return nil
	})
}
func (j *Journal) Events(ctx context.Context) ([]p.Event, error) {
	rows, err := j.db.QueryContext(ctx, "SELECT data FROM node_events WHERE acked=0 ORDER BY task_id,sequence LIMIT 1000")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []p.Event{}
	for rows.Next() {
		var raw string
		var e p.Event
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &e); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}
func (j *Journal) Ack(ctx context.Context, e p.Event) error {
	_, err := j.db.ExecContext(ctx, "UPDATE node_events SET acked=1 WHERE task_id=$1 AND sequence<=$2", e.TaskID, e.Sequence)
	return err
}
func (j *Journal) BeginControl(ctx context.Context, t p.Task, c p.Control) (p.ControlReceipt, bool, error) {
	result := p.ControlReceipt{TaskID: t.ID, Attempt: t.Attempt, Control: c, Status: "pending"}
	fresh := false
	err := j.transaction(ctx, func(tx *sql.Tx) error {
		var raw, fingerprint string
		err := tx.QueryRowContext(ctx, "SELECT data,fingerprint FROM node_controls WHERE task_id=$1 AND id=$2", t.ID, c.ID).Scan(&raw, &fingerprint)
		if err == nil {
			if fingerprint != p.Fingerprint(c) {
				return p.ErrConflict
			}
			return json.Unmarshal([]byte(raw), &result)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO node_controls(task_id,id,fingerprint,status,data) VALUES($1,$2,$3,$4,$5)", t.ID, c.ID, p.Fingerprint(c), result.Status, marshal(result))
		fresh = err == nil
		return err
	})
	return result, fresh, err
}
func (j *Journal) FinishControl(ctx context.Context, c p.ControlReceipt) error {
	_, err := j.db.ExecContext(ctx, "UPDATE node_controls SET status=$3,data=$4 WHERE task_id=$1 AND id=$2", c.TaskID, c.Control.ID, c.Status, marshal(c))
	return err
}
func (j *Journal) ControlReceipts(ctx context.Context) ([]p.ControlReceipt, error) {
	rows, err := j.db.QueryContext(ctx, "SELECT data FROM node_controls WHERE acked=0 AND status!='pending' ORDER BY task_id,id LIMIT 1000")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []p.ControlReceipt{}
	for rows.Next() {
		var raw string
		var c p.ControlReceipt
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &c); err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}
func (j *Journal) AckControl(ctx context.Context, c p.ControlReceipt) error {
	_, err := j.db.ExecContext(ctx, "UPDATE node_controls SET acked=1 WHERE task_id=$1 AND id=$2", c.TaskID, c.Control.ID)
	return err
}
