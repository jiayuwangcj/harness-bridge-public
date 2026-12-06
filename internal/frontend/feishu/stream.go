package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type previewEvidence struct {
	Phase    string            `json:"phase"`
	Card     string            `json:"card,omitempty"`
	Message  string            `json:"message,omitempty"`
	Sequence int               `json:"sequence"`
	LastCall int64             `json:"last_call,omitempty"`
	Started  int64             `json:"started"`
	SentText string            `json:"sent_text,omitempty"`
	Pending  *previewOperation `json:"pending,omitempty"`
	Error    string            `json:"error,omitempty"`
	Rejected bool              `json:"rejected,omitempty"`
}

type previewOperation struct {
	Kind     string `json:"kind"`
	UUID     string `json:"uuid"`
	Text     string `json:"text,omitempty"`
	Sequence int    `json:"sequence"`
	Created  int64  `json:"created"`
}

func (f *Frontend) openStreams(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_previews(task_id TEXT PRIMARY KEY,attempt TEXT NOT NULL,request TEXT NOT NULL,text TEXT NOT NULL,revision BIGINT NOT NULL,terminal INTEGER NOT NULL DEFAULT 0,evidence TEXT NOT NULL DEFAULT '{"phase":"new"}',updated BIGINT NOT NULL DEFAULT 0);`)
	return err
}

func (f *Frontend) collectPreview(ctx context.Context, tx *sql.Tx, task p.Task, event p.Event, text string, appendText bool) error {
	if f.preview == nil {
		return nil
	}
	var previous, attempt, request string
	var revision int64
	err := tx.QueryRowContext(ctx, "SELECT text,attempt,request,revision FROM hb_feishu_previews WHERE task_id=?", task.ID).Scan(&previous, &attempt, &request, &revision)
	raw, _ := json.Marshal(task.Request)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && (attempt != task.Attempt || request != string(raw)) {
		return p.ErrForbidden
	}
	if event.State.Terminal() {
		_, err = tx.ExecContext(ctx, "UPDATE hb_feishu_previews SET terminal=1 WHERE task_id=?", task.ID)
		return err
	}
	if text == "" || event.Sequence <= revision || (task.State.Terminal() && errors.Is(err, sql.ErrNoRows)) {
		return nil
	}
	if appendText && previous != "" {
		text = previous + "\n\n" + text
	}
	text = limitPreview(text)
	if !p.ValidPreview(text) {
		return p.ErrInvalid
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_previews(task_id,attempt,request,text,revision) VALUES(?,?,?,?,?) ON CONFLICT(task_id) DO UPDATE SET text=excluded.text,revision=excluded.revision", task.ID, task.Attempt, string(raw), text, event.Sequence)
	return err
}

func limitPreview(text string) string {
	if p.ValidPreview(text) {
		return text
	}
	runes := []rune(text)
	lo, hi := 0, len(runes)
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if p.ValidPreview(string(runes[:mid]) + "\n\n…完整内容见最终回复。") {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return string(runes[:lo]) + "\n\n…完整内容见最终回复。"
}

func (f *Frontend) savePreview(ctx context.Context, task string, e previewEvidence) error {
	raw, _ := json.Marshal(e)
	_, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_previews SET evidence=?,updated=? WHERE task_id=?", string(raw), time.Now().UnixMilli(), task)
	return err
}

func (f *Frontend) StreamsOnce(ctx context.Context) error {
	if f.preview == nil {
		return nil
	}
	rows, err := f.db.QueryContext(ctx, `SELECT task_id FROM hb_feishu_previews WHERE json_extract(evidence,'$.phase')!='closed' ORDER BY updated,task_id LIMIT 16`)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			break
		}
		ids = append(ids, id)
	}
	if rowErr := rows.Err(); err == nil {
		err = rowErr
	}
	rows.Close()
	if err != nil {
		return err
	}
	var first error
	for _, id := range ids {
		if _, busy := f.previewActive.LoadOrStore(id, true); busy {
			continue
		}
		err = f.streamTask(ctx, id, false)
		f.previewActive.Delete(id)
		if err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (f *Frontend) streamTask(ctx context.Context, id string, recoverPending bool) error {
	if f.preview == nil {
		return p.ErrUnsupported
	}
	var attempt, request, text, raw string
	var terminal int
	var updated int64
	if err := f.db.QueryRowContext(ctx, "SELECT attempt,request,text,terminal,evidence,updated FROM hb_feishu_previews WHERE task_id=?", id).Scan(&attempt, &request, &text, &terminal, &raw, &updated); err != nil {
		return err
	}
	var r p.Request
	var e previewEvidence
	if json.Unmarshal([]byte(request), &r) != nil || json.Unmarshal([]byte(raw), &e) != nil || !f.authorized(r) {
		return p.ErrForbidden
	}
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	task, err := f.client.Get(readCtx, id)
	cancel()
	if err != nil {
		return err
	}
	if task.ID != id || task.Attempt != attempt || p.Fingerprint(task.Request) != p.Fingerprint(r) {
		return p.ErrForbidden
	}
	if e.Phase == "closed" {
		return nil
	}
	now := time.Now().UnixMilli()
	defer func() {
		_, _ = f.db.ExecContext(ctx, "UPDATE hb_feishu_previews SET updated=? WHERE task_id=?", now, id)
	}()
	closing := terminal != 0 || e.Started != 0 && now-e.Started >= int64((8*time.Minute)/time.Millisecond)
	if task.State.Terminal() && terminal == 0 {
		return nil
	}
	if e.Pending != nil {
		if closing && e.Card != "" && e.Pending.Kind != "close" {
			e.Pending = nil
		} else if !recoverPending || e.Pending.Kind == "create" && !e.Rejected || now-e.Pending.Created > int64((55*time.Minute)/time.Millisecond) {
			return nil
		}
	}
	if e.Pending == nil {
		if closing {
			if e.Card == "" {
				e.Phase = "closed"
				return f.savePreview(ctx, id, e)
			}
			if e.SentText != text && e.Message != "" && e.Phase != "blocked" {
				e.Pending = &previewOperation{Kind: "update", Text: text}
			} else {
				e.Pending = &previewOperation{Kind: "close"}
			}
		} else {
			if e.Phase == "blocked" {
				return nil
			}
			if now-e.LastCall < 1000 {
				return nil
			}
			switch {
			case e.Card == "":
				e.Pending = &previewOperation{Kind: "create", Text: text}
				e.Started = now
			case e.Message == "":
				e.Pending = &previewOperation{Kind: "send"}
			case e.SentText != text:
				e.Pending = &previewOperation{Kind: "update", Text: text}
			default:
				return nil
			}
		}
		if e.Pending.Kind == "update" || e.Pending.Kind == "close" {
			e.Sequence++
		}
		e.Pending.Sequence = e.Sequence
		e.Pending.Created = now
		e.Pending.UUID = p.Key("feishu-preview", id, attempt, e.Pending.Kind, fmt.Sprint(e.Sequence))[:32]
	}
	op := *e.Pending
	e.LastCall = now
	e.Phase = "pending"
	e.Rejected = false
	if err = f.savePreview(ctx, id, e); err != nil {
		return err
	}
	callCtx, done := context.WithTimeout(ctx, 5*time.Second)
	defer done()
	switch op.Kind {
	case "create":
		e.Card, err = f.preview.Create(callCtx, op.Text)
	case "send":
		e.Message, err = f.preview.Send(callCtx, task, e.Card, op.UUID)
	case "update":
		err = f.preview.Update(callCtx, e.Card, op.Text, op.Sequence, op.UUID)
	case "close":
		err = f.preview.Close(callCtx, e.Card, op.Sequence, op.UUID)
	default:
		err = p.ErrInvalid
	}
	if err != nil {
		e.Phase = "blocked"
		e.Error = "preview_" + op.Kind + "_unconfirmed"
		var api *sendError
		if errors.As(err, &api) {
			e.Error = fmt.Sprintf("preview_%s_feishu_%d", op.Kind, api.Code)
			e.Rejected = api.Code != 0
		}
		if saveErr := f.savePreview(ctx, id, e); saveErr != nil {
			return saveErr
		}
		return err
	}
	e.Pending = nil
	e.Rejected = false
	e.Error = ""
	e.Phase = "live"
	if op.Kind == "create" || op.Kind == "update" {
		e.SentText = op.Text
	}
	if op.Kind == "close" {
		e.Phase = "closed"
	}
	return f.savePreview(ctx, id, e)
}

func (f *Frontend) streamRecoveryChoices(ctx context.Context, in Inbound) ([]string, []noticeAction, error) {
	raw, _ := json.Marshal(in.Request.Origin)
	rows, err := f.db.QueryContext(ctx, `SELECT task_id,evidence,request FROM hb_feishu_previews WHERE json_extract(request,'$.origin')=json(?) AND json_extract(evidence,'$.pending') IS NOT NULL LIMIT 8`, string(raw))
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var lines []string
	var actions []noticeAction
	for rows.Next() {
		var id, rawEvidence, rawRequest string
		if err = rows.Scan(&id, &rawEvidence, &rawRequest); err != nil {
			return nil, nil, err
		}
		var r p.Request
		var e previewEvidence
		if json.Unmarshal([]byte(rawRequest), &r) != nil || json.Unmarshal([]byte(rawEvidence), &e) != nil {
			return nil, nil, p.ErrInvalid
		}
		if r.Target != in.Request.Target || r.Workspace != in.Request.Workspace || r.WorkspacePath != in.Request.WorkspacePath || r.Session != in.Request.Session {
			continue
		}
		lines = append(lines, "实时进展待核对："+e.Error)
		actions = append(actions, noticeAction{Label: "查看实时进展", Command: "/recover stream " + id})
	}
	return lines, actions, rows.Err()
}

func (f *Frontend) recoverStream(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) < 1 || len(args) > 2 || len(args) == 2 && args[1] != "resume" {
		return f.agentError(ctx, id, in, p.ErrInvalid)
	}
	var request, raw string
	if err := f.db.QueryRowContext(ctx, "SELECT request,evidence FROM hb_feishu_previews WHERE task_id=?", args[0]).Scan(&request, &raw); err != nil {
		return f.agentError(ctx, id, in, p.ErrNotFound)
	}
	var r p.Request
	var e previewEvidence
	if json.Unmarshal([]byte(request), &r) != nil || json.Unmarshal([]byte(raw), &e) != nil || r.Origin != in.Request.Origin || r.Target != in.Request.Target || r.Workspace != in.Request.Workspace || r.WorkspacePath != in.Request.WorkspacePath || r.Session != in.Request.Session || !f.authorized(r) {
		return f.agentError(ctx, id, in, p.ErrForbidden)
	}
	if len(args) == 2 {
		if _, busy := f.previewActive.LoadOrStore(args[0], true); busy {
			return p.ErrUnavailable
		}
		err := f.streamTask(ctx, args[0], true)
		f.previewActive.Delete(args[0])
		if err != nil {
			return f.agentError(ctx, id, in, err)
		}
		if err = f.db.QueryRowContext(ctx, "SELECT evidence FROM hb_feishu_previews WHERE task_id=?", args[0]).Scan(&raw); err != nil {
			return err
		}
		if json.Unmarshal([]byte(raw), &e) != nil {
			return p.ErrInvalid
		}
	}
	text := "实时进展：" + e.Phase
	if e.Error != "" {
		text += "\n诊断：" + e.Error
	}
	var actions []noticeAction
	if e.Pending != nil {
		if e.Pending.Kind == "create" && !e.Rejected {
			text += "\n卡片创建结果未确认，已停止自动重试；最终回复照常投递。"
		} else {
			text += "\n可恢复同一卡片的原操作，最终回复照常投递。"
			actions = append(actions, noticeAction{Label: "恢复实时进展", Command: "/recover stream " + args[0] + " resume"})
		}
	}
	return f.finishChoices(ctx, id, in, strings.TrimSpace(text), actions...)
}
