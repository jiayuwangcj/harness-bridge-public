package feishu

import (
	"context"
	"database/sql"
	"encoding/json"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type handoffHeld struct {
	Source     string  `json:"source"`
	Supplement string  `json:"supplement"`
	In         Inbound `json:"in"`
}

func heldKind(h handoff) string { return "handoff_input:" + h.ID }

// Capture only local messages that have never crossed task admission. Unknown
// steer calls are copied as observations and never converted into new requests.
func (f *Frontend) captureHandoffQueue(ctx context.Context, tx *sql.Tx, h *handoff) error {
	rows, err := tx.QueryContext(ctx, "SELECT id,source,data,state,choice FROM hb_feishu_supplements WHERE scope=? AND state IN ('queued','chosen','applying','unknown') ORDER BY rowid", sessionScope(h.Source.Request))
	if err != nil {
		return err
	}
	type item struct{ id, source, raw, state, choice string }
	var items []item
	for rows.Next() {
		var v item
		if err = rows.Scan(&v.id, &v.source, &v.raw, &v.state, &v.choice); err != nil {
			break
		}
		items = append(items, v)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	for _, entry := range items {
		var v supplement
		if json.Unmarshal([]byte(entry.raw), &v) != nil || sessionScope(v.In.Request) != sessionScope(h.Source.Request) {
			return p.ErrForbidden
		}
		if entry.state == "chosen" && entry.choice == "cancel" {
			continue
		}
		if entry.state == "chosen" || entry.state == "applying" {
			return p.ErrConflict
		}
		observation, _ := json.Marshal(map[string]any{"type": "hb/local_input_at_switch", "state": entry.state, "input": v.In.Request.Input, "original_text": v.Text, "task": v.Task.ID, "attempt": v.Task.Attempt, "notice": "Local queue inputs have not entered inference. Unknown adjustments may already have been applied; never replay unknown calls."})
		h.Local = append(h.Local, observation)
		if entry.state != "queued" {
			continue
		}
		var attempted bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_admission_attempts WHERE id=?)", entry.source).Scan(&attempted); err != nil {
			return err
		}
		if attempted {
			return p.ErrConflict
		}
		result, e := tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET kind=?,done=0 WHERE id=? AND task_id='' AND done=1", heldKind(*h), entry.source)
		if e != nil {
			return e
		}
		n, e := result.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return p.ErrConflict
		}
		h.Held = append(h.Held, handoffHeld{Source: entry.source, Supplement: entry.id, In: v.In})
		v.Result = "这条原文正在随 Agent 交接保存；不会提交到旧目标。"
		raw, _ := json.Marshal(v)
		if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='handoff',data=?,dirty=1 WHERE id=? AND state='queued'", string(raw), entry.id); err != nil {
			return err
		}
	}
	return nil
}

// Releasing or cancelling the handoff and restoring its unadmitted inputs commit
// together. A user withdrawal wins: done inputs are never revived by recovery.
func (f *Frontend) releaseHandoffQueue(ctx context.Context, tx *sql.Tx, h handoff, applied bool) error {
	for _, held := range h.Held {
		var kind string
		var done bool
		if err := tx.QueryRowContext(ctx, "SELECT kind,done FROM hb_feishu_ingress WHERE id=?", held.Source).Scan(&kind, &done); err != nil {
			return err
		}
		var raw string
		if err := tx.QueryRowContext(ctx, "SELECT data FROM hb_feishu_supplements WHERE id=?", held.Supplement).Scan(&raw); err != nil {
			return err
		}
		var v supplement
		if json.Unmarshal([]byte(raw), &v) != nil {
			return p.ErrInvalid
		}
		state := "cancelled"
		v.Result = "这条尚未提交的消息已撤回，不会发送给模型。"
		if kind == heldKind(h) && !done {
			in := held.In
			if applied {
				in.Request.Target = h.Destination.Request.Target
				in.Request.Workspace = h.Destination.Request.Workspace
				in.Request.WorkspacePath = h.Destination.Request.WorkspacePath
				in.Request.Session = h.Destination.Request.Session
				in.Request.Context = nil
				in.QueueApproval = ""
				in.Planned = true
				state = "handed_off"
				v.Result = "原文已交接，将按原顺序在新 Agent 上排队。"
			} else {
				state = "queued"
				v.Result = "交接已撤销，这条消息在原 Agent 的队列中保留。"
			}
			encoded, _ := json.Marshal(in)
			// A cancelled handoff restores the original locally held queue (done=1).
			_, err := tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET kind='submit',done=?,data=? WHERE id=? AND kind=? AND done=0", !applied, string(encoded), held.Source, heldKind(h))
			if err != nil {
				return err
			}
		}
		encoded, _ := json.Marshal(v)
		if _, err := tx.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state=?,data=?,dirty=1 WHERE id=? AND state='handoff'", state, string(encoded), held.Supplement); err != nil {
			return err
		}
	}
	return nil
}
func (f *Frontend) cancelHandoffLocked(ctx context.Context, h handoff) error {
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	if err = tx.QueryRowContext(ctx, "SELECT state FROM hb_feishu_handoffs WHERE id=?", h.ID).Scan(&state); err != nil {
		return err
	}
	if state == "applied" || state == "cancelled" {
		return nil
	}
	if err = f.releaseHandoffQueue(ctx, tx, h, false); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_handoffs SET state='cancelled',error='' WHERE id=?", h.ID); err != nil {
		return err
	}
	return tx.Commit()
}
