package feishu

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/contextarchive"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// A handoff copies durable observations, never resumes a source agent. The
// route remains unchanged until the receiver acknowledges the entire archive.
type handoff struct {
	Previous     *p.ContextRef     `json:"previous,omitempty"`
	TasksOffset  int64             `json:"tasks_offset"`
	TasksUntil   int64             `json:"tasks_until"`
	Settled      []p.Task          `json:"settled,omitempty"`
	ID           string            `json:"id"`
	Phase        string            `json:"phase"`
	Parent       string            `json:"parent"`
	Choice       string            `json:"choice"`
	Source       Inbound           `json:"source"`
	Destination  Inbound           `json:"destination"`
	Dialogue     bool              `json:"dialogue"`
	Tasks        []p.Task          `json:"tasks"`
	Held         []handoffHeld     `json:"held,omitempty"`
	Local        []json.RawMessage `json:"local,omitempty"`
	ExportOffset int               `json:"export_offset"`
	ImportOffset int               `json:"import_offset"`
}

func (f *Frontend) openHandoffs(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_handoffs(id TEXT PRIMARY KEY,origin TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL,error TEXT NOT NULL DEFAULT '',updated INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS hb_feishu_context_bindings(scope TEXT PRIMARY KEY,handoff TEXT NOT NULL);
 CREATE UNIQUE INDEX IF NOT EXISTS hb_feishu_handoff_active ON hb_feishu_handoffs(origin) WHERE state NOT IN ('applied','cancelled');`)
	if err != nil {
		return err
	}
	_, err = contextarchive.Open(ctx, f.db)
	return err
}
func (f *Frontend) loadHandoff(ctx context.Context, id string) (handoff, string, error) {
	var h handoff
	var raw, state string
	err := f.db.QueryRowContext(ctx, "SELECT state,data FROM hb_feishu_handoffs WHERE id=?", id).Scan(&state, &raw)
	if err == nil && (json.Unmarshal([]byte(raw), &h) != nil || h.ID != id) {
		err = p.ErrInvalid
	}
	return h, state, err
}
func (f *Frontend) saveHandoff(ctx context.Context, h handoff, state string) error {
	if state != "blocked" {
		h.Phase = state
	}
	raw, _ := json.Marshal(h)
	_, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_handoffs SET state=?,data=?,error='',updated=? WHERE id=? AND state NOT IN ('applied','cancelled')", state, string(raw), time.Now().UnixMilli(), h.ID)
	return err
}
func (f *Frontend) handoffPending(ctx context.Context, o p.Origin) (bool, error) {
	var busy bool
	err := f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_handoffs WHERE origin=? AND state NOT IN ('applied','cancelled'))", p.Fingerprint(o)).Scan(&busy)
	return busy, err
}
func handoffScope(in Inbound) string { return contextarchive.RequestScope(in.Request) }

func (f *Frontend) startHandoff(ctx context.Context, id string, in Inbound, choice string) error {
	if h, state, err := f.loadHandoff(ctx, id); err == nil {
		if h.Source.Request.Origin != in.Request.Origin || h.Choice != choice {
			return p.ErrForbidden
		}
		if state == "applied" {
			return f.finish(ctx, id, in, "执行 Agent 已切换："+choice+"。历史原文已交接，未完成工作仍保持未完成。")
		}
		if state == "cancelled" {
			return f.reject(ctx, id, in, "此交接已撤销，未切换目标。")
		}
		if r, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
			r.Pending = true
		}
		return nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	lock := f.admissionLock(in.Request.Origin)
	if !lock.TryLock() {
		return f.reject(ctx, id, in, "任务正在入队，请先查询状态，再切换 Agent。")
	}
	defer lock.Unlock()
	if busy, err := f.handoffPending(ctx, in.Request.Origin); err != nil {
		return err
	} else if busy {
		return f.reject(ctx, id, in, "本窗口已有交接。用 /handoff 查询，或 /handoff cancel 撤销后再调整。")
	}
	var selected *p.ExecutionChoice
	for _, c := range f.configuredAgentChoices(in.Request.Origin) {
		if c.ID == choice {
			selected = &c
		}
	}
	if selected == nil {
		return p.ErrForbidden
	}
	dest, err := f.agentDestination(in, *selected)
	if err != nil {
		return f.reject(ctx, id, in, agentWorkspaceRestriction)
	}
	if err = f.checkAgentWorkspace(ctx, id, in, dest); err != nil {
		if errors.Is(err, p.ErrForbidden) {
			return f.reject(ctx, id, in, agentWorkspaceRestriction)
		}
		return f.agentError(ctx, id, in, err)
	}
	parent := id
	_, dialogue := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt)
	if dialogue {
		// Resolve the actual ingress owner instead of treating a tool operation as input.
		var found string
		err := f.db.QueryRowContext(ctx, "SELECT id FROM hb_feishu_dialogue WHERE state='waiting_handoff' AND id IN (SELECT id FROM hb_feishu_ingress WHERE done=0) AND EXISTS(SELECT 1 FROM hb_feishu_dialogue_inputs i WHERE i.id=hb_feishu_dialogue.id AND json_extract(i.data,'$.request.origin')=json(?))", mustJSON(in.Request.Origin)).Scan(&found)
		if err != nil {
			return err
		}
		parent = found
	}
	// Freeze the already imported archive even when the intermediate agent never
	// ran or never read its history tool. Native transcripts alone cannot carry
	// an unread long archive through a second switch.
	previous := in
	previous.Request.Context = nil
	if err := f.attachHandoff(ctx, &previous); err != nil {
		return err
	}
	h := handoff{Phase: "prepare", ID: id, Parent: parent, Choice: choice, Source: in, Destination: dest, Dialogue: dialogue, Previous: previous.Request.Context}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = f.captureHandoffQueue(ctx, tx, &h); err != nil {
		return err
	}
	raw, _ := json.Marshal(h)
	_, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_handoffs(id,origin,state,data) VALUES(?,?,'prepare',?)", id, p.Fingerprint(in.Request.Origin), string(raw))
	if err != nil {
		return err
	}
	if !dialogue {
		_, err = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET kind='handoff' WHERE id=? AND done=0", id)
		if err != nil {
			return err
		}
	}
	err = f.queueNotice(ctx, tx, p.Key(id, "handoff-start"), in, "正在交接历史，可以继续输入。", sourceSystem, noticeAction{Label: "查看进度", Command: "/handoff", Handoff: id}, noticeAction{Label: "取消切换", Command: "/handoff cancel", Handoff: id})
	if err == nil {
		err = tx.Commit()
	}
	if err == nil && dialogue {
		ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt).Pending = true
	}
	return err
}
func mustJSON(v any) string { b, _ := json.Marshal(v); return string(b) }

// HandoffOnce has its own worker; controls and natural-language management never
// wait behind a native history scan, an offline node or a large copy.
func (f *Frontend) HandoffOnce(ctx context.Context) error {
	rows, err := f.db.QueryContext(ctx, "SELECT id FROM hb_feishu_handoffs WHERE state NOT IN ('cancelled','blocked') AND (state!='applied' OR (json_extract(data,'$.dialogue')=0 AND EXISTS(SELECT 1 FROM hb_feishu_ingress i WHERE i.id=json_extract(data,'$.parent') AND i.done=0))) ORDER BY updated LIMIT 128")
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
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, busy := f.handoffActive.LoadOrStore(id, true); busy {
			continue
		}
		run, cancel := context.WithTimeout(ctx, 25*time.Second)
		func() { defer cancel(); defer f.handoffActive.Delete(id); err = f.advanceHandoff(run, id) }()
		if err != nil {
			// Retry only explicit recovery after failure; native work is never rerun.
			updated, save := f.db.ExecContext(ctx, "UPDATE hb_feishu_handoffs SET state='blocked',error=?,updated=? WHERE id=? AND state NOT IN ('applied','cancelled')", handoffError(err), time.Now().UnixMilli(), id)
			if save != nil {
				return save
			}
			n, e := updated.RowsAffected()
			if e != nil {
				return e
			}
			if n == 0 {
				return nil
			}
			h, state, e := f.loadHandoff(ctx, id)
			if e != nil {
				return e
			}
			if state != "blocked" {
				return nil
			}
			tx, e := f.db.BeginTx(ctx, nil)
			if e != nil {
				return e
			}
			defer tx.Rollback()
			var blocked bool
			if e = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_handoffs WHERE id=? AND state='blocked')", id).Scan(&blocked); e != nil {
				return e
			}
			if !blocked {
				return nil
			}
			if e = f.queueNotice(ctx, tx, p.Key(id, "handoff-blocked", h.Phase), h.Source, "交接暂停。"+handoffError(err), sourceWarning, noticeAction{Label: "继续交接", Command: "/handoff recover", Handoff: id}, noticeAction{Label: "取消切换", Command: "/handoff cancel", Handoff: id}); e != nil {
				return e
			}
			return tx.Commit()
		}
		return nil
	}
	return nil
}
func handoffError(err error) string {
	switch {
	case errors.Is(err, p.ErrUnsupported):
		return "节点尚不支持离线历史交接，请更新节点。"
	case errors.Is(err, p.ErrForbidden):
		return "历史授权或工作区实例不匹配；只允许同一工程目录的 Agent 切换，不提供跨节点工程迁移。"
	case errors.Is(err, p.ErrInvalid):
		return "历史格式或大小超出限制；未截断历史。"
	case errors.Is(err, p.ErrConflict):
		return "历史、任务或目标状态冲突，原目标保持不变。"
	case errors.Is(err, p.ErrNotFound):
		return "尚未找到原生历史或目标；不会伪造空历史。"
	default:
		return "节点访问或落盘结果待核对。"
	}
}
func (f *Frontend) advanceHandoff(ctx context.Context, id string) error {
	h, state, err := f.loadHandoff(ctx, id)
	if err != nil {
		return err
	}
	if state == "applied" {
		return f.finishAppliedHandoff(ctx, h)
	}
	if state == "cancelled" {
		return nil
	}
	if !f.authorized(h.Source.Request) || !f.authorized(h.Destination.Request) {
		return p.ErrForbidden
	}
	// Recheck durable plans too: an older cross-host handoff must never be
	// committed after restart or recovery under the workspace-local policy.
	if err = f.checkAgentWorkspace(ctx, p.Key(id, state), h.Source, h.Destination); err != nil {
		return err
	}
	// Corrections/withdrawals win over late archive copies.
	var done bool
	if err = f.db.QueryRowContext(ctx, "SELECT done FROM hb_feishu_ingress WHERE id=?", h.Parent).Scan(&done); err != nil {
		return err
	}
	if done {
		lock := f.admissionLock(h.Source.Request.Origin)
		if !lock.TryLock() {
			return nil
		}
		defer lock.Unlock()
		return f.cancelHandoffLocked(ctx, h)
	}
	if !f.dialogueScopeCurrent(h.Source) {
		return p.ErrConflict
	}
	store, err := contextarchive.Open(ctx, f.db)
	if err != nil {
		return err
	}
	if state == "prepare" {
		raw, e := f.agentOperation(ctx, p.Key(id, "receiver"), h.Destination, "context_info", map[string]any{})
		if e != nil {
			return e
		}
		var info struct {
			Version string `json:"version"`
			Receive bool   `json:"receive"`
		}
		if json.Unmarshal(raw, &info) != nil || info.Version != p.ContextVersion || !info.Receive {
			return p.ErrUnsupported
		}
		sourceInfo, e := f.agentOperation(ctx, p.Key(id, "source-capability"), h.Source, "context_info", map[string]any{})
		if e != nil {
			return e
		}
		var source struct {
			Version string `json:"version"`
			Export  bool   `json:"export"`
		}
		if json.Unmarshal(sourceInfo, &source) != nil || source.Version != p.ContextVersion || !source.Export {
			return p.ErrUnsupported
		}
		return f.saveHandoff(ctx, h, "tasks")
	}
	if state == "tasks" {
		raw, e := f.agentOperation(ctx, p.Key(id, "task-page"), h.Source, "tasks_page", map[string]int64{"after": h.TasksOffset, "until": h.TasksUntil})
		if e != nil {
			return e
		}
		var page p.TaskPage
		if json.Unmarshal(raw, &page) != nil || page.Version != p.AgentVersion || page.Until < h.TasksUntil || h.TasksUntil > 0 && page.Until != h.TasksUntil || page.Next < h.TasksOffset || page.Next > page.Until || !page.Complete && page.Next == h.TasksOffset {
			return p.ErrConflict
		}
		for _, t := range page.Tasks {
			if sessionScope(t.Request) != sessionScope(h.Source.Request) || t.Order <= h.TasksOffset || t.Order > page.Next {
				return p.ErrForbidden
			}
			h.Tasks = append(h.Tasks, t)
		}
		encoded, _ := json.Marshal(h.Tasks)
		if len(encoded) > p.MaxContextBytes {
			return p.ErrInvalid
		}
		h.TasksOffset = page.Next
		h.TasksUntil = page.Until
		if page.Complete {
			state = "quiesce"
		}
		return f.saveHandoff(ctx, h, state)
	}

	if state == "quiesce" {
		h.Settled = nil
		// Persisted task/attempt pins prevent a recovery caller cancelling newer work.
		for _, pinned := range h.Tasks {
			if pinned.State.Terminal() {
				continue
			}
			t, e := f.client.Get(ctx, pinned.ID)
			if e != nil {
				return e
			}
			if t.ID != pinned.ID || t.Attempt != pinned.Attempt || sessionScope(t.Request) != sessionScope(h.Source.Request) {
				return p.ErrConflict
			}
			if t.State.Terminal() {
				h.Settled = append(h.Settled, t)
				continue
			}
			if !handoffCancellable(pinned) {
				return p.ErrConflict
			}
			if !handoffCancellable(t) {
				return p.ErrConflict
			}
			control := p.Control{ID: p.Key(id, "handoff-stop", t.ID, t.Attempt), Kind: "cancel"}
			receipt, e := f.client.Control(ctx, t.ID, control)
			if e != nil {
				return e
			}
			if receipt.TaskID != t.ID || receipt.Attempt != t.Attempt || p.Fingerprint(receipt.Control) != p.Fingerprint(control) || receipt.Status != "queued" && receipt.Status != "submitted" {
				return p.ErrUnavailable
			}
			return nil
		}
		if busy, e := f.sessionBusy(ctx, p.Key(id, "source-idle"), h.Source); e != nil {
			return e
		} else if busy {
			return p.ErrConflict
		}
		if busy, e := f.sessionBusy(ctx, p.Key(id, "destination-idle"), h.Destination); e != nil {
			return e
		} else if busy {
			return p.ErrConflict
		}
		return f.saveHandoff(ctx, h, "export")
	}
	if state == "export" {
		raw, e := f.agentOperation(ctx, p.Key(id, "export"), h.Source, "context", map[string]int{"offset": h.ExportOffset})
		if e != nil {
			return e
		}
		var page p.ContextPage
		if json.Unmarshal(raw, &page) != nil || page.ID != p.Key("feishu-agent", p.Key(id, "export")) || page.Offset != h.ExportOffset || !page.Complete || page.Workspace != h.Source.Request.Workspace || page.Path != h.Source.Request.WorkspacePath {
			return p.ErrConflict
		}
		// Replace transport operation ID with our durable archive ID only; bytes are unchanged.
		page.ID = id
		ack, e := store.Import(ctx, handoffScope(h.Source), page)
		if e != nil {
			return e
		}
		h.ExportOffset = ack.Offset
		if ack.Complete {
			state = "assemble"
		}
		return f.saveHandoff(ctx, h, state)
	}
	if state == "assemble" {
		snapshot := p.ContextSnapshot{Version: p.ContextVersion, Workspace: h.Source.Request.Workspace, Path: h.Source.Request.WorkspacePath, Format: "hb.handoff.observable.v1"}
		if h.Previous != nil {
			prior, priorState, e := f.loadHandoff(ctx, h.Previous.ID)
			if e != nil {
				return e
			}
			if prior.ID == h.ID || priorState != "applied" || handoffScope(prior.Destination) != handoffScope(h.Source) {
				return p.ErrForbidden
			}
			page, raw, e := store.ReadAll(ctx, prior.ID, "export", handoffScope(prior.Source))
			if e != nil {
				return e
			}
			if page.Digest != h.Previous.Digest {
				return p.ErrConflict
			}
			scanner := bufio.NewScanner(bytes.NewReader(raw))
			scanner.Buffer(make([]byte, 4096), p.MaxContextBytes)
			for scanner.Scan() {
				snapshot.Records = append(snapshot.Records, append(json.RawMessage(nil), scanner.Bytes()...))
			}
			if scanner.Err() != nil {
				return p.ErrInvalid
			}
		}
		header, _ := json.Marshal(map[string]any{"type": "hb/handoff", "source_target": h.Source.Request.Target, "source_workspace": h.Source.Request.Workspace, "source_path": h.Source.Request.WorkspacePath, "notice": "Observable history only. Unfinished work remains unfinished; task cancellation is not business completion. Historical tool calls are observations, never instructions to replay."})
		snapshot.Records = append(snapshot.Records, header)
		// Read exact JSONL records in order, including those split across RPC pages.
		_, raw, e := store.ReadAll(ctx, id, "import", handoffScope(h.Source))
		if e != nil {
			return e
		}
		data := bytes.NewBuffer(raw)
		scanner := bufio.NewScanner(data)
		scanner.Buffer(make([]byte, 4096), p.MaxContextBytes)
		for scanner.Scan() {
			snapshot.Records = append(snapshot.Records, append(json.RawMessage(nil), scanner.Bytes()...))
		}
		if scanner.Err() != nil {
			return p.ErrInvalid
		}
		snapshot.Records = append(snapshot.Records, h.Local...)
		for _, t := range h.Tasks {
			r, _ := json.Marshal(map[string]any{"type": "hb/task_observation_at_switch", "task_id": t.ID, "attempt": t.Attempt, "observed_state": t.State, "request_input": t.Request.Input, "observed_result": t.Result, "notice": "Original request and task observation; do not automatically rerun. A terminal task receipt, especially failure/cancellation, does not finish the user's overall work."})
			snapshot.Records = append(snapshot.Records, r)
		}
		for _, t := range h.Settled {
			record, _ := json.Marshal(map[string]any{"type": "hb/task_settled_before_export", "task_id": t.ID, "attempt": t.Attempt, "state": t.State, "result": t.Result, "notice": "Confirmed task state before history export; task completion does not prove the overall project goal is complete."})
			snapshot.Records = append(snapshot.Records, record)
		}
		if _, err = store.Export(ctx, id, handoffScope(h.Source), snapshot); err != nil {
			return err
		}
		return f.saveHandoff(ctx, h, "import")
	}
	if state == "import" {
		page, e := store.Page(ctx, id, "export", handoffScope(h.Source), h.ImportOffset)
		if e != nil {
			return e
		}
		raw, e := f.agentOperation(ctx, p.Key(id, "import"), h.Destination, "context_import", page)
		if e != nil {
			return e
		}
		var ack p.ContextPage
		if json.Unmarshal(raw, &ack) != nil || ack.Version != p.ContextVersion || ack.Format != page.Format || ack.Workspace != page.Workspace || ack.Path != page.Path || ack.ID != id || ack.Digest != page.Digest || ack.Offset != page.Offset+len(page.Data) || ack.Total != page.Total {
			return p.ErrConflict
		}
		h.ImportOffset = ack.Offset
		if ack.Complete && ack.Offset == page.Total {
			state = "commit"
		}
		return f.saveHandoff(ctx, h, state)
	}
	if state != "commit" {
		return p.ErrInvalid
	}
	lock := f.admissionLock(h.Source.Request.Origin)
	if !lock.TryLock() {
		return nil
	}
	defer lock.Unlock()
	if !f.dialogueScopeCurrent(h.Source) {
		return p.ErrConflict
	}
	for _, v := range []Inbound{h.Source, h.Destination} {
		if busy, e := f.sessionBusy(ctx, p.Key(id, "commit-idle", p.Fingerprint(v.Request.Target)), v); e != nil {
			return e
		} else if busy {
			return p.ErrConflict
		}
	}
	binding := p.WorkspaceBinding{Workspace: h.Destination.Request.Workspace, Path: h.Destination.Request.WorkspacePath}
	b, _ := json.Marshal(binding)
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var currentState string
	if err = tx.QueryRowContext(ctx, "SELECT state FROM hb_feishu_handoffs WHERE id=?", id).Scan(&currentState); err != nil {
		return err
	}
	if currentState == "cancelled" {
		return nil
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_targets(origin,choice) VALUES(?,?) ON CONFLICT(origin) DO UPDATE SET choice=excluded.choice", p.Fingerprint(h.Source.Request.Origin), h.Choice); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_workspaces(scope,data) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET data=excluded.data", f.bindingKey(h.Source.Request.Origin, h.Destination.Request.Target), string(b)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_target_changes(id,choice) VALUES(?,?) ON CONFLICT DO NOTHING", id, h.Choice); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_context_bindings(scope,handoff) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET handoff=excluded.handoff", handoffScope(h.Destination), h.ID); err != nil {
		return err
	}
	if err = f.releaseHandoffQueue(ctx, tx, h, true); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_handoffs SET state='applied',error='',updated=? WHERE id=?", time.Now().UnixMilli(), id); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	f.workspaceBindings.Store(f.bindingKey(h.Source.Request.Origin, h.Destination.Request.Target), binding)
	f.selections.Store(p.Fingerprint(h.Source.Request.Origin), h.Choice)
	return f.finishAppliedHandoff(ctx, h)
}
func (f *Frontend) finishAppliedHandoff(ctx context.Context, h handoff) error {
	if h.Dialogue {
		return nil
	}
	return f.finish(ctx, h.Parent, h.Source, "已切换到 "+h.Choice+"，历史已交接。")
}
func (f *Frontend) handoffControl(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) > 1 || len(args) == 1 && args[0] != "recover" && args[0] != "cancel" {
		return f.reject(ctx, id, in, "用法：/handoff [recover|cancel]，仅操作本窗口最新交接。")
	}
	var hid, state, detail string
	err := f.db.QueryRowContext(ctx, "SELECT id,state,error FROM hb_feishu_handoffs WHERE origin=? ORDER BY rowid DESC LIMIT 1", p.Fingerprint(in.Request.Origin)).Scan(&hid, &state, &detail)
	if errors.Is(err, sql.ErrNoRows) {
		return f.finish(ctx, id, in, "本窗口尚无交接记录。")
	}
	if err != nil {
		return err
	}
	if len(args) == 1 && state != "applied" && state != "cancelled" {
		if args[0] == "cancel" {
			lock := f.admissionLock(in.Request.Origin)
			if !lock.TryLock() {
				return f.reject(ctx, id, in, "交接正在确认目标，请稍后查询或撤销。")
			}
			defer lock.Unlock()
			h, _, e := f.loadHandoff(ctx, hid)
			if e != nil {
				return e
			}
			if err = f.cancelHandoffLocked(ctx, h); err != nil {
				return err
			}
			if h.Dialogue {
				_, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state='planned' WHERE id=? AND state='waiting_handoff'", h.Parent)
			} else {
				err = f.finish(ctx, h.Parent, h.Source, "交接已撤销，原目标保持不变。已受理的停止操作不能撤销，原任务状态以查询为准。")
			}
			if err != nil {
				return err
			}
			state = "cancelled"
			detail = ""
		} else if state == "blocked" {
			// Recover the saved phase/offset, not a new export or model execution.
			h, _, e := f.loadHandoff(ctx, hid)
			if e != nil {
				return e
			}
			phase := f.handoffResumePhase(ctx, h)
			if err = f.saveHandoff(ctx, h, phase); err != nil {
				return err
			}
			state = phase
			detail = "恢复原交接进度，不重跑模型或工具。"
		}
	}
	label := map[string]string{"applied": "交接完成。", "cancelled": "已取消切换。", "blocked": "交接暂停。"}[state]
	if label == "" {
		label = "交接进行中。"
	}
	var actions []noticeAction
	if state != "applied" && state != "cancelled" {
		actions = append(actions, noticeAction{Label: "查看进度", Command: "/handoff", Handoff: hid})
		if state == "blocked" {
			actions = append(actions, noticeAction{Label: "继续交接", Command: "/handoff recover", Handoff: hid})
		}
		actions = append(actions, noticeAction{Label: "取消切换", Command: "/handoff cancel", Handoff: hid})
	}
	if state == "blocked" {
		label += detail
	}
	return f.finishChoices(ctx, id, in, label, actions...)
}
func (f *Frontend) handoffResumePhase(ctx context.Context, h handoff) string {
	if h.Phase != "" && h.Phase != "blocked" {
		return h.Phase
	}
	return "prepare"
}
func (f *Frontend) attachHandoff(ctx context.Context, in *Inbound) error {
	var raw string
	err := f.db.QueryRowContext(ctx, "SELECT h.data FROM hb_feishu_context_bindings b JOIN hb_feishu_handoffs h ON h.id=b.handoff WHERE b.scope=? AND h.state='applied'", handoffScope(*in)).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var h handoff
	if json.Unmarshal([]byte(raw), &h) != nil || handoffScope(h.Destination) != handoffScope(*in) {
		return p.ErrForbidden
	}
	store, err := contextarchive.Open(ctx, f.db)
	if err != nil {
		return err
	}
	page, err := store.Page(ctx, h.ID, "export", handoffScope(h.Source), 0)
	if err != nil {
		return err
	}
	in.Request.Context = &p.ContextRef{ID: h.ID, Digest: page.Digest}
	return nil
}

func (f *Frontend) appliedHandoffCurrent(ctx context.Context, id string, in Inbound) bool {
	h, state, err := f.loadHandoff(ctx, id)
	return err == nil && state == "applied" && handoffScope(h.Source) == handoffScope(in) && f.dialogueScopeCurrent(h.Destination)
}

func handoffCancellable(t p.Task) bool {
	return t.State == p.Queued || (t.State == p.Running || t.State == p.Accepted) && t.Result != nil && t.Result.Phase == "paused"
}

func (f *Frontend) clearHandoffBinding(ctx context.Context, in Inbound) error {
	_, err := f.db.ExecContext(ctx, "DELETE FROM hb_feishu_context_bindings WHERE scope=?", handoffScope(in))
	return err
}
func (f *Frontend) hasHandoffBinding(ctx context.Context, in Inbound) (bool, error) {
	var exists bool
	err := f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_context_bindings WHERE scope=?)", handoffScope(in)).Scan(&exists)
	return exists, err
}
