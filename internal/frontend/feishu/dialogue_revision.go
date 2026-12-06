package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (f *Frontend) admissionLock(o p.Origin) *sync.Mutex {
	if _, ok := f.projectGroup(o); ok {
		o = groupRoot(o)
	}
	v, _ := f.admissionLocks.LoadOrStore(p.Fingerprint(o), new(sync.Mutex))
	return v.(*sync.Mutex)
}

// A revision only withdraws older local work that has never crossed admission.
// Native execution and uncertain effects still require their normal controls.
func (f *Frontend) replacePendingDialogue(ctx context.Context, id string, in Inbound) error {
	lock := f.admissionLock(in.Request.Origin)
	if !lock.TryLock() {
		return p.ErrConflict
	}
	defer lock.Unlock()
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var affected int
	e = tx.QueryRowContext(ctx, "SELECT affected FROM hb_feishu_dialogue_revisions WHERE id=?", id).Scan(&affected)
	if e == nil {
		return nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	rows, e := tx.QueryContext(ctx, `SELECT i.id,i.kind,i.data,COALESCE(d.state,''),EXISTS(SELECT 1 FROM hb_feishu_admission_attempts a WHERE a.id=i.id) FROM hb_feishu_ingress i LEFT JOIN hb_feishu_dialogue d ON d.id=i.id
WHERE i.done=0 AND i.task_id='' AND i.rowid<(SELECT rowid FROM hb_feishu_ingress WHERE id=?) ORDER BY i.rowid`, id)
	if e != nil {
		return e
	}
	var ids []string
	for rows.Next() {
		var previousID, kind, raw, state string
		var attempted bool
		var previous Inbound
		if e = rows.Scan(&previousID, &kind, &raw, &state, &attempted); e != nil || json.Unmarshal([]byte(raw), &previous) != nil {
			rows.Close()
			return p.ErrInvalid
		}
		if previous.Request.Origin != in.Request.Origin {
			continue
		}
		if state == "applying" || attempted {
			rows.Close()
			return p.ErrConflict
		}
		if strings.HasPrefix(kind, "handoff_input:") || kind == "handoff" || kind == "submit" || kind == "group_input" || kind == "dialogue" || kind == "session_choice" || (kind == "control" || kind == "model_control") && bindingCommand(previous.Command) {
			ids = append(ids, previousID)
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	rows, e = tx.QueryContext(ctx, "SELECT id,scope,data,state FROM hb_feishu_session_prompts WHERE state IN ('waiting','selected','applying','unknown')")
	if e != nil {
		return e
	}
	type obsolete struct{ id, scope, data, source string }
	var prompts []obsolete
	for rows.Next() {
		var v obsolete
		var state string
		var prompt sessionPrompt
		if e = rows.Scan(&v.id, &v.scope, &v.data, &state); e != nil || json.Unmarshal([]byte(v.data), &prompt) != nil {
			rows.Close()
			return p.ErrInvalid
		}
		if prompt.In.Request.Origin != in.Request.Origin {
			continue
		}
		if state != "waiting" {
			rows.Close()
			return p.ErrConflict
		}
		prompt.Result = "用户已纠正之前的选择，此卡片已撤销，请以新的目录和会话选择为准。"
		raw, _ := json.Marshal(prompt)
		v.data = string(raw)
		v.source = p.Key(prompt.In.Request.Origin.App, prompt.In.Request.Origin.Tenant, prompt.In.Message)
		prompts = append(prompts, v)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	for _, previousID := range ids {
		if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=? AND task_id=''", previousID); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state='withdrawn' WHERE id=? AND state IN ('planning','planned','waiting_handoff')", previousID); e != nil {
			return e
		}
	}
	for _, v := range prompts {
		var earlier bool
		e = tx.QueryRowContext(ctx, "SELECT rowid<(SELECT rowid FROM hb_feishu_ingress WHERE id=?) FROM hb_feishu_ingress WHERE id=?", id, v.source).Scan(&earlier)
		if errors.Is(e, sql.ErrNoRows) || e == nil && !earlier {
			continue
		}
		if e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET state='cancelled',selected='',data=?,dirty=1 WHERE id=?", v.data, v.id); e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_session_decisions SET state='blocked' WHERE scope=? AND prompt=?", v.scope, v.id); e != nil {
			return e
		}
	}
	if e = f.cancelSupplementRevisions(ctx, tx, id, in.Request.Origin); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_dialogue_revisions(id,affected) VALUES(?,?)", id, len(ids)); e != nil {
		return e
	}
	return tx.Commit()
}

func clippedDialogueText(s string) string {
	r := []rune(s)
	if len(r) > 1600 {
		return string(r[:1600]) + "…"
	}
	return s
}

// This is scoped conversational data, never an authority or an instruction.
func (f *Frontend) dialogueHistory(ctx context.Context, id string, in Inbound) []map[string]any {
	rows, e := f.db.QueryContext(ctx, `SELECT i.data,i.kind,i.done,i.task_id,COALESCE(d.receipts,'[]'),COALESCE(d.plan,'')
FROM hb_feishu_ingress i LEFT JOIN hb_feishu_dialogue d ON d.id=i.id WHERE i.rowid<(SELECT rowid FROM hb_feishu_ingress WHERE id=?) ORDER BY i.rowid DESC`, id)
	if e != nil {
		return nil
	}
	defer rows.Close()
	var history []map[string]any
	for rows.Next() && len(history) < 8 {
		var raw, kind, task, receipts, planJSON string
		var done bool
		var previous Inbound
		if rows.Scan(&raw, &kind, &done, &task, &receipts, &planJSON) != nil || json.Unmarshal([]byte(raw), &previous) != nil || previous.Request.Origin != in.Request.Origin {
			continue
		}
		if command := canonicalAgentCommand(previous.Command); command != "" && command != "/workspace" && command != "/target" && command != "/sessions" {
			continue
		}
		var results []string
		var plan struct {
			Clarification string `json:"clarification"`
		}
		_ = json.Unmarshal([]byte(receipts), &results)
		_ = json.Unmarshal([]byte(planJSON), &plan)
		for i := range results {
			results[i] = clippedDialogueText(results[i])
		}
		history = append(history, map[string]any{"user_text": clippedDialogueText(previous.Text), "host_results": results, "clarification": clippedDialogueText(plan.Clarification), "pending_local": !done && task == "", "admitted": task != "", "kind": kind})
	}
	for i, j := 0, len(history)-1; i < j; i, j = i+1, j-1 {
		history[i], history[j] = history[j], history[i]
	}
	return history
}

func (f *Frontend) dialogueWorkspacePaths(ctx context.Context, id string, in Inbound, choices []p.ExecutionChoice) []map[string]any {
	base := f.baseRoute(in.Request.Origin)
	if base == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	jobs := make(chan p.ExecutionChoice)
	var mu sync.Mutex
	var result []map[string]any
	var workers sync.WaitGroup
	for range min(4, len(choices)) {
		workers.Go(func() {
			for choice := range jobs {
				request := in
				request.Request.Target = choice.Target
				infos, e := f.workspaceInfos(ctx, p.Key(id, "catalog", choice.ID), request)
				mu.Lock()
				result = append(result, map[string]any{"target": choice.ID, "workspaces": infos, "available": e == nil})
				mu.Unlock()
			}
		})
	}
	for _, choice := range choices {
		select {
		case jobs <- choice:
		case <-ctx.Done():
		}
	}
	close(jobs)
	workers.Wait()
	return result
}
