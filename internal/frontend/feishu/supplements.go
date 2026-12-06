package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

const maxSupplementText = 8000

type supplementReceiptKey struct{}

type supplement struct {
	In      Inbound `json:"in"`
	Task    p.Task  `json:"task"`
	Text    string  `json:"text"`
	Queue   bool    `json:"queue"`
	Recover bool    `json:"recover,omitempty"`
	Result  string  `json:"result,omitempty"`
}

func (f *Frontend) openSupplements(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_supplements(id TEXT PRIMARY KEY,source TEXT NOT NULL,scope TEXT NOT NULL,data TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'waiting',choice TEXT NOT NULL DEFAULT '',message TEXT NOT NULL DEFAULT '',expires BIGINT NOT NULL,first_attempt BIGINT NOT NULL DEFAULT 0,dirty INTEGER NOT NULL DEFAULT 1,initial_card TEXT NOT NULL);
 UPDATE hb_feishu_supplements SET state='unknown',dirty=1 WHERE state='applying';
 UPDATE hb_feishu_supplements SET state='queued',dirty=1 WHERE state='waiting' AND json_extract(data,'$.queue')=1 AND expires>=strftime('%s','now');`)
	return err
}
func (f *Frontend) cancelSupplementRevisions(ctx context.Context, tx *sql.Tx, id string, origin p.Origin) error {
	rows, err := tx.QueryContext(ctx, "SELECT s.id,s.data FROM hb_feishu_supplements s JOIN hb_feishu_ingress i ON i.id=s.source WHERE s.state IN ('waiting','queued') AND i.rowid<(SELECT rowid FROM hb_feishu_ingress WHERE id=?)", id)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var pid, raw string
		if err = rows.Scan(&pid, &raw); err != nil {
			rows.Close()
			return err
		}
		var v supplement
		if json.Unmarshal([]byte(raw), &v) != nil {
			rows.Close()
			return p.ErrUnavailable
		}
		if v.In.Request.Origin == origin {
			ids = append(ids, pid)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, pid := range ids {
		if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='cancelled',dirty=1 WHERE id=? AND state IN ('waiting','queued')", pid); err != nil {
			return err
		}
	}
	return nil
}
func runningSupplement(t p.Task) bool {
	return (t.State == p.Dispatching || t.State == p.Accepted || t.State == p.Running) && (t.Result == nil || t.Result.Phase != "paused")
}
func (f *Frontend) supplementScope(v supplement) bool {
	route := f.route(v.In.Request.Origin)
	if route == nil || !f.authorized(v.In.Request) {
		return false
	}
	current := v.In
	applyWorkspaceRoute(&current, *route)
	return sessionScope(current.Request) == sessionScope(v.In.Request) && sessionScope(v.Task.Request) == sessionScope(v.In.Request)
}
func (f *Frontend) offerSupplement(ctx context.Context, id string, in Inbound) (bool, error) {
	if in.QueueApproval != "" {
		var source, scope, state, choice string
		err := f.db.QueryRowContext(ctx, "SELECT source,scope,state,choice FROM hb_feishu_supplements WHERE id=?", in.QueueApproval).Scan(&source, &scope, &state, &choice)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return true, err
		}
		if err != nil || source != id || scope != sessionScope(in.Request) || state != "done" || choice != "queue" {
			return true, f.reject(ctx, id, in, "排队记录已失效，内容未提交。")
		}
		return false, nil
	}
	if _, ok := f.client.(port.AgentManager); !ok {
		return false, nil
	}
	raw, err := f.agentOperation(ctx, p.Key(id, "supplement-active"), in, "ps", map[string]any{})
	if errors.Is(err, p.ErrUnsupported) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	var tasks []p.Task
	if json.Unmarshal(raw, &tasks) != nil {
		return true, p.ErrUnavailable
	}
	var active []p.Task
	for _, task := range tasks {
		if runningSupplement(task) && sessionScope(task.Request) == sessionScope(in.Request) {
			active = append(active, task)
		}
	}
	if len(active) == 0 {
		var queued string
		e := f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_supplements WHERE scope=? AND state='queued' ORDER BY rowid LIMIT 1", sessionScope(in.Request)).Scan(&queued)
		if errors.Is(e, sql.ErrNoRows) {
			return false, nil
		}
		if e != nil {
			return true, e
		}
		var older supplement
		if json.Unmarshal([]byte(queued), &older) != nil {
			return true, p.ErrUnavailable
		}
		return true, f.stageSupplement(ctx, id, in, older.Task, in.Text, true)
	}
	if len(active) > 1 {
		return true, f.reject(ctx, id, in, "存在多个活动任务，未自动选择追加目标。请先查询并指定任务。")
	}
	if len(in.Text) > maxSupplementText {
		return false, nil // Long project requests retain normal queued-task semantics.
	}
	return true, f.stageSupplement(ctx, id, in, active[0], in.Text, true)
}
func (f *Frontend) stageSupplement(ctx context.Context, id string, in Inbound, task p.Task, text string, queue bool) error {
	if len(in.Resources) > 0 || in.History != nil {
		return f.reject(ctx, id, in, "本次补充包含附件或历史读取，尚未追加。请作为独立任务提交；不会仅追加文字而丢弃附件。")
	}
	if strings.TrimSpace(text) == "" || len(text) > maxSupplementText {
		return f.reject(ctx, id, in, "请提供完整补充内容（不超过 8000 字节）；尚未追加。")
	}
	v := supplement{In: in, Task: task, Text: text, Queue: queue}
	if (!runningSupplement(task) && !(queue && task.State.Terminal())) || !f.supplementScope(v) {
		return f.reject(ctx, id, in, "追加目标已经结束、暂停或工作目录发生变化，未提交补充内容。")
	}
	pid := p.Key("supplement", sessionScope(in.Request), id, task.ID, task.Attempt)[:24]
	state, choice := "queued", ""
	if !queue {
		state, choice = "chosen", "append"
	}
	initial := renderSupplement(pid, v, state, f.config.CardActions)
	body, _ := json.Marshal(map[string]any{"content": initial, "msg_type": "interactive", "uuid": p.Key("supplement-card", pid)[:32], "reply_in_thread": in.Request.Origin.Thread != ""})
	if len(body) > 28000 {
		return f.reject(ctx, id, in, "补充原文超过单张卡片的容量，尚未提交。请拆分后发送；不会截断原文。")
	}
	raw, _ := json.Marshal(v)
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists int
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_supplements WHERE id=?", pid).Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='superseded',dirty=1 WHERE scope=? AND state='waiting'", sessionScope(in.Request)); err != nil {
			return err
		}
		source := p.Key(in.Request.Origin.App, in.Request.Origin.Tenant, in.Message)
		if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_supplements(id,source,scope,data,state,choice,expires,initial_card) VALUES(?,?,?,?,?,?,?,?)", pid, source, sessionScope(in.Request), string(raw), state, choice, time.Now().Add(30*time.Minute).Unix(), initial); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=? AND task_id=''", id); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	textReply := "已排队，当前任务结束后执行。"
	if !queue {
		textReply = "新方向已记录，正在提交给原任务；不会停止当前任务。"
	}
	if f.selectionSender == nil {
		textReply += "\n原文：\n" + text + "\n取消：/append cancel " + pid + "\n调整：/append adjust " + pid
	}
	// A visible card already contains the queue status. Avoid a second status message.
	if f.selectionSender != nil && queue {
		if _, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); !ok {
			return nil
		}
	}
	return f.finish(context.WithValue(ctx, supplementReceiptKey{}, true), id, in, textReply)
}
func renderSupplement(id string, v supplement, state string, buttons bool) string {
	elements := []any{map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": v.Text}}}
	result := v.Result
	if result == "" {
		result = map[string]string{"queued": "已排队。取消可撤回；调整可立即追加方向。", "waiting": "等待提交。", "chosen": "正在提交。", "unknown": "追加结果待核对。", "superseded": "已被新内容替换。", "cancelled": "已取消，未提交。", "expired": "操作已过期，未提交。", "stale": "任务或目录已变化，未提交。"}[state]
	}
	elements = append(elements, map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": result}})
	if state == "waiting" || state == "queued" {
		if buttons {
			button := func(label, choice string) any {
				return map[string]any{"tag": "button", "text": map[string]string{"tag": "plain_text", "content": label}, "type": "default", "value": map[string]string{"hb_action": "supplement_choice", "prompt": id, "choice": choice}}
			}
			actions := []any{button("取消", "cancel"), button("调整", "append")}
			elements = append(elements, compactActions(actions))
		} else {
			elements = append(elements, map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": "调整：/append adjust " + id + "\n取消：/append cancel " + id}})
		}
	}
	card := map[string]any{"config": map[string]bool{"update_multi": true}, "elements": elements}
	applyPanel(card, sourceSystem, "排队消息")
	raw, _ := json.Marshal(card)
	return string(raw)
}
func (f *Frontend) acceptSupplementCard(ctx context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	toast := func(s string) (*callback.CardActionTriggerResponse, error) {
		return &callback.CardActionTriggerResponse{Toast: &callback.Toast{Type: "info", Content: s}}, nil
	}
	pid, _ := event.Event.Action.Value["prompt"].(string)
	choice, _ := event.Event.Action.Value["choice"].(string)
	var raw, message string
	err := f.db.QueryRowContext(ctx, "SELECT data,message FROM hb_feishu_supplements WHERE id=?", pid).Scan(&raw, &message)
	if errors.Is(err, sql.ErrNoRows) {
		return toast("这条消息的操作已失效。")
	}
	if err != nil {
		return nil, err
	}
	var v supplement
	if json.Unmarshal([]byte(raw), &v) != nil {
		return nil, p.ErrUnavailable
	}
	o := v.In.Request.Origin
	operator := event.Event.Operator
	c := event.Event.Context
	if !f.config.CardActions || message == "" || message != c.OpenMessageID || c.OpenChatID != o.Chat || operator.OpenID != o.Actor || value(operator.TenantKey) != o.Tenant || event.EventV2Base.Header.TenantKey != o.Tenant {
		return toast("用户、窗口或卡片不匹配，未执行。")
	}
	if err = f.chooseSupplement(ctx, pid, choice, v.In.Request); err != nil {
		return toast("这条消息的操作已失效或已处理，未重复执行。")
	}
	return toast("选择已记录；仅处理这张卡片展示的原文和任务。")
}
func (f *Frontend) chooseSupplement(ctx context.Context, pid, choice string, request p.Request) error {
	if choice == "adjust" {
		choice = "append"
	}
	if choice != "append" && choice != "queue" && choice != "cancel" && choice != "recover" {
		return p.ErrInvalid
	}
	var raw, state, message string
	var expires int64
	if err := f.db.QueryRowContext(ctx, "SELECT data,state,expires,message FROM hb_feishu_supplements WHERE id=?", pid).Scan(&raw, &state, &expires, &message); err != nil {
		return err
	}
	var v supplement
	if json.Unmarshal([]byte(raw), &v) != nil {
		return p.ErrUnavailable
	}
	if sessionScope(request) != sessionScope(v.In.Request) || !f.authorized(v.In.Request) || choice != "cancel" && !f.supplementScope(v) {
		return p.ErrForbidden
	}
	if choice == "recover" {
		if state != "unknown" {
			return p.ErrConflict
		}
		v.Recover = true
		v.Result = ""
		encoded, _ := json.Marshal(v)
		result, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='chosen',data=?,dirty=1 WHERE id=? AND state='unknown' AND choice='append'", string(encoded), pid)
		if err != nil {
			return err
		}
		n, _ := result.RowsAffected()
		if n != 1 {
			return p.ErrConflict
		}
		return nil
	}
	if (state != "waiting" && state != "queued") || state == "waiting" && time.Now().Unix() > expires || choice == "queue" && !v.Queue {
		return p.ErrConflict
	}
	if choice != "cancel" && message == "" && f.selectionSender != nil {
		return p.ErrConflict
	}
	result, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET choice=?,state='chosen',dirty=1 WHERE id=? AND state=?", choice, pid, state)
	if err != nil {
		return err
	}
	n, _ := result.RowsAffected()
	if n != 1 {
		return p.ErrConflict
	}
	return nil
}
func (f *Frontend) supplementCommand(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return f.reject(ctx, id, in, "用法：/append adjust|cancel|recover [消息编号]")
	}
	choice := args[0]
	if choice == "confirm" || choice == "adjust" {
		choice = "append"
	}
	pid := ""
	if len(args) == 2 {
		pid = args[1]
	} else {
		states := "('waiting','queued')"
		if choice == "recover" {
			states = "('unknown')"
		}
		rows, err := f.db.QueryContext(ctx, "SELECT id FROM hb_feishu_supplements WHERE scope=? AND state IN "+states+" ORDER BY rowid DESC LIMIT 2", sessionScope(in.Request))
		if err != nil {
			return err
		}
		var ids []string
		for rows.Next() {
			var v string
			if err = rows.Scan(&v); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, v)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(ids) != 1 {
			return f.reject(ctx, id, in, "有多条排队消息或未找到可操作内容，请使用对应卡片或指定消息编号。")
		}
		pid = ids[0]
	}
	if err := f.chooseSupplement(ctx, pid, choice, in.Request); err != nil {
		return f.agentError(ctx, id, in, err)
	}
	return f.finish(ctx, id, in, "选择已记录，将核对卡片中的原文及目标任务；不会把其他消息追加进去。")
}
func (f *Frontend) finishSupplement(ctx context.Context, id string, v supplement, state, result string) error {
	v.Result = result
	raw, _ := json.Marshal(v)
	_, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state=?,data=?,dirty=1 WHERE id=?", state, string(raw), id)
	return err
}

// Default queues and explicit adjustments are durable before this worker acts.
// An interrupted control becomes unknown, requiring an explicit recovery call
// with the same idempotency key, payload and original task; never a new task.
func (f *Frontend) SupplementOnce(ctx context.Context) error {
	var pid, raw, choice, source, state string
	err := f.db.QueryRowContext(ctx, "SELECT id,data,choice,source,state FROM hb_feishu_supplements WHERE state IN ('chosen','applying') ORDER BY rowid LIMIT 1").Scan(&pid, &raw, &choice, &source, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return f.queuedSupplementOnce(ctx)
	}
	if err != nil {
		return err
	}
	var v supplement
	if json.Unmarshal([]byte(raw), &v) != nil {
		return p.ErrUnavailable
	}
	lock := f.admissionLock(v.In.Request.Origin)
	if !lock.TryLock() {
		return nil
	}
	defer lock.Unlock()
	var currentState, currentData, currentChoice string
	if err = f.db.QueryRowContext(ctx, "SELECT state,data,choice FROM hb_feishu_supplements WHERE id=?", pid).Scan(&currentState, &currentData, &currentChoice); err != nil {
		return err
	}
	if currentState != state || currentData != raw || currentChoice != choice {
		return nil
	}
	if state == "applying" {
		return f.finishSupplement(ctx, pid, v, "unknown", "")
	}
	if choice == "cancel" {
		return f.finishSupplement(ctx, pid, v, "cancelled", "")
	}
	if !f.supplementScope(v) {
		if v.Recover {
			return f.finishSupplement(ctx, pid, v, "unknown", "工作目录或授权已经变化，本次未重发；此前追加的结果仍需在原任务中核对。")
		}
		return f.finishSupplement(ctx, pid, v, "stale", "")
	}

	if choice == "queue" {
		return f.finishSupplement(ctx, pid, v, "queued", "")
	}

	// Always fetch the original task, never choose whichever task is now current.
	task, err := f.client.Get(ctx, v.Task.ID)
	if err != nil {
		return err
	}
	if !v.Recover && v.Queue && task.ID == v.Task.ID && task.Attempt == v.Task.Attempt && sessionScope(task.Request) == sessionScope(v.Task.Request) && !runningSupplement(task) {
		return f.finishSupplement(ctx, pid, v, "queued", "")
	}
	if task.ID != v.Task.ID || task.Attempt != v.Task.Attempt || sessionScope(task.Request) != sessionScope(v.Task.Request) || !v.Recover && !runningSupplement(task) {
		if v.Recover {
			return f.finishSupplement(ctx, pid, v, "unknown", "原任务身份无法核对，本次未重发，也没有把内容追加到其他任务。")
		}
		return f.finishSupplement(ctx, pid, v, "stale", "")
	}
	claimed, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='applying',dirty=1 WHERE id=? AND state='chosen'", pid)
	if err != nil {
		return err
	}
	n, _ := claimed.RowsAffected()
	if n != 1 {
		return nil
	}
	payload, _ := json.Marshal(map[string]string{"text": v.Text})
	control := p.Control{ID: p.Key("confirmed-supplement", pid), Kind: "steer", Payload: payload}
	receipt, err := f.client.Control(ctx, v.Task.ID, control)
	if err != nil {
		if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrUnsupported) || errors.Is(err, p.ErrInvalid) || errors.Is(err, p.ErrConflict) {
			if v.Recover {
				return f.finishSupplement(ctx, pid, v, "unknown", "本次核对未受理；此前追加结果仍未确认，未作为新任务提交。")
			}
			if v.Queue {
				return f.finishSupplement(ctx, pid, v, "queued", "即时调整未受理，这条内容继续排队；当前任务未被停止。")
			}
			return f.finishSupplement(ctx, pid, v, "rejected", "调整未受理，请先核对原任务状态。")
		}
		return f.finishSupplement(ctx, pid, v, "unknown", "")
	}
	if receipt.TaskID != v.Task.ID || receipt.Attempt != v.Task.Attempt || p.Fingerprint(receipt.Control) != p.Fingerprint(control) {
		return f.finishSupplement(ctx, pid, v, "unknown", "")
	}
	if receipt.Status == "unknown" || receipt.Status == "pending" {
		return f.finishSupplement(ctx, pid, v, "unknown", "")
	}
	if receipt.Status != "queued" && receipt.Status != "submitted" {
		return f.finishSupplement(ctx, pid, v, "unknown", "")
	}
	return f.finishSupplement(ctx, pid, v, "done", fmt.Sprintf("已提交这段原文的追加请求：%s。实际处理状态请看原任务；没有创建新任务。", receipt.Status))
}

type planningSupplement struct {
	ID           string   `json:"id"`
	Text         string   `json:"text"`
	Task         string   `json:"task"`
	State        string   `json:"state"`
	QueueAllowed bool     `json:"queue_allowed"`
	Actions      []string `json:"actions"`
}

func (f *Frontend) pendingSupplementContext(ctx context.Context, in Inbound) []planningSupplement {
	rows, err := f.db.QueryContext(ctx, "SELECT id,data,state,expires,message,choice FROM hb_feishu_supplements WHERE scope=? AND state IN ('waiting','queued','chosen','unknown') ORDER BY rowid DESC LIMIT 4", sessionScope(in.Request))
	if err != nil {
		return nil
	}
	defer rows.Close()
	items := []planningSupplement{}
	for rows.Next() {
		var id, raw, state, message, choice string
		var expires int64
		if rows.Scan(&id, &raw, &state, &expires, &message, &choice) != nil {
			return nil
		}
		var v supplement
		if json.Unmarshal([]byte(raw), &v) != nil {
			return nil
		}
		// Frozen text in earlier management history is not a live confirmation.
		// Offer only operations the current scoped record can actually accept.
		if sessionScope(v.In.Request) != sessionScope(in.Request) || sessionScope(v.Task.Request) != sessionScope(in.Request) {
			continue
		}
		actions := []string{}
		if state == "queued" || state == "waiting" && time.Now().Unix() <= expires {
			actions = append(actions, "cancel "+id)
			if message != "" || f.selectionSender == nil {
				actions = append(actions, "adjust "+id)

			}
		}
		if state == "unknown" && choice == "append" {
			actions = append(actions, "recover "+id)
		}
		items = append(items, planningSupplement{ID: id, Text: v.Text, Task: v.Task.ID, State: state, QueueAllowed: v.Queue, Actions: actions})
	}
	if rows.Err() != nil {
		return nil
	}
	return items
}

func (f *Frontend) SupplementUIOnce(ctx context.Context) error {
	if f.selectionSender == nil {
		return nil
	}
	rows, err := f.db.QueryContext(ctx, "SELECT id,data,message,state,first_attempt,expires,initial_card FROM hb_feishu_supplements WHERE dirty=1 ORDER BY rowid LIMIT 32")
	if err != nil {
		return err
	}
	type item struct {
		id, raw, message, state, initial string
		first, expires                   int64
	}
	var all []item
	for rows.Next() {
		var v item
		if err = rows.Scan(&v.id, &v.raw, &v.message, &v.state, &v.first, &v.expires, &v.initial); err != nil {
			rows.Close()
			return err
		}
		all = append(all, v)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	var first error
	for _, entry := range all {
		var v supplement
		if json.Unmarshal([]byte(entry.raw), &v) != nil {
			return p.ErrUnavailable
		}
		if !f.authorized(v.In.Request) {
			continue
		}
		now := time.Now().Unix()
		state := entry.state
		if state == "waiting" {
			if now > entry.expires {
				state = "expired"
			} else if !f.supplementScope(v) {
				state = "stale"
			} else {
				task, e := f.client.Get(ctx, v.Task.ID)
				if e != nil {
					if first == nil {
						first = e
					}
					continue
				}
				if task.ID != v.Task.ID || task.Attempt != v.Task.Attempt || sessionScope(task.Request) != sessionScope(v.Task.Request) || !runningSupplement(task) {
					state = "stale"
				}
			}
			if state != entry.state {
				result, e := f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state=?,dirty=1 WHERE id=? AND state='waiting' AND data=?", state, entry.id, entry.raw)
				if e != nil {
					return e
				}
				n, _ := result.RowsAffected()
				if n != 1 {
					continue
				}
				entry.state = state
			}
		}
		if entry.message == "" && entry.first == 0 && state != "waiting" && state != "queued" {
			_, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET dirty=0 WHERE id=? AND state=?", entry.id, state)
			if err != nil {
				return err
			}
			continue
		}
		if entry.message == "" && entry.first > 0 && now-entry.first > 55*60 {
			if first == nil {
				first = p.ErrConflict
			}
			continue
		}
		if entry.first == 0 {
			if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET first_attempt=? WHERE id=?", now, entry.id); err != nil {
				return err
			}
		}
		rendered := renderSupplement(entry.id, v, state, f.config.CardActions)
		content := rendered
		if entry.message == "" {
			content = entry.initial
		}
		message, e := f.selectionSender(ctx, v.In.Message, entry.message, p.Key("supplement-card", entry.id)[:32], v.In.Request.Origin.Thread != "", content)
		if e != nil || message == "" {
			if first == nil {
				first = p.ErrUnavailable
			}
			continue
		}
		if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET message=? WHERE id=? AND message=''", message, entry.id); err != nil {
			return err
		}
		if entry.message == "" && (state != "waiting" && state != "queued" || entry.initial != rendered) {
			continue
		}
		if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET dirty=0 WHERE id=? AND state=? AND data=?", entry.id, entry.state, entry.raw); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Default queue admission stays local and cancellable until its pinned activity
// has a proven terminal state and no other task in this exact session is busy.
// Failed lookups, paused/unknown tasks and route changes never release it early.
func (f *Frontend) queuedSupplementOnce(ctx context.Context) error {
	rows, err := f.db.QueryContext(ctx, "SELECT id,data,source FROM hb_feishu_supplements WHERE state='queued' ORDER BY rowid LIMIT 128")
	if err != nil {
		return err
	}
	type item struct{ id, raw, source string }
	var all []item
	for rows.Next() {
		var v item
		if err = rows.Scan(&v.id, &v.raw, &v.source); err != nil {
			break
		}
		all = append(all, v)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	blocked := map[string]bool{}
	var first error
	for _, entry := range all {
		var v supplement
		if json.Unmarshal([]byte(entry.raw), &v) != nil {
			return p.ErrUnavailable
		}
		scope := sessionScope(v.In.Request)
		if blocked[scope] {
			continue
		}
		blocked[scope] = true
		lock := f.admissionLock(v.In.Request.Origin)
		if !lock.TryLock() {
			continue
		}
		progressed, e := func() (bool, error) {
			defer lock.Unlock()
			var state, raw string
			if e := f.db.QueryRowContext(ctx, "SELECT state,data FROM hb_feishu_supplements WHERE id=?", entry.id).Scan(&state, &raw); e != nil {
				return false, e
			}
			if state != "queued" || raw != entry.raw {
				return false, nil
			}
			if busy, e := f.handoffPending(ctx, v.In.Request.Origin); e != nil || busy {
				return false, e
			}
			if !v.Queue {
				return false, p.ErrForbidden
			}
			if !f.supplementScope(v) {
				return true, f.finishSupplement(ctx, entry.id, v, "stale", "工作目录或执行目标已变化，这条排队消息未提交，也没有改投其他目录。")
			}
			task, e := f.client.Get(ctx, v.Task.ID)
			if e != nil {
				return false, e
			}
			if task.ID != v.Task.ID || task.Attempt != v.Task.Attempt || sessionScope(task.Request) != sessionScope(v.Task.Request) {
				return true, f.finishSupplement(ctx, entry.id, v, "stale", "原任务身份已变化，这条排队内容没有提交。")
			}
			if !task.State.Terminal() {
				return false, nil
			}
			busy, e := f.sessionBusy(ctx, p.Key(entry.id, "queue-idle"), v.In)
			if e != nil {
				return false, e
			}
			if busy {
				return false, nil
			}
			// A previously released local message must cross admission first. This keeps
			// FIFO even in the gap between restoring ingress and the Hub accepting it.
			var pending bool
			origin, _ := json.Marshal(v.In.Request.Origin)
			e = f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_ingress WHERE kind='submit' AND done=0 AND json_extract(data,'$.request.origin')=json(?))", string(origin)).Scan(&pending)
			if e != nil || pending {
				return false, e
			}
			v.In.QueueApproval = entry.id
			v.In.Planned = true
			encoded, _ := json.Marshal(v.In)
			v.Result = "已转入任务队列；后续执行状态以任务回执为准。"
			data, _ := json.Marshal(v)
			tx, e := f.db.BeginTx(ctx, nil)
			if e != nil {
				return false, e
			}
			defer tx.Rollback()
			claimed, e := tx.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='done',choice='queue',data=?,dirty=1 WHERE id=? AND state='queued' AND data=?", string(data), entry.id, entry.raw)
			if e != nil {
				return false, e
			}
			n, e := claimed.RowsAffected()
			if e != nil || n != 1 {
				return false, e
			}
			changed, e := tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET kind='submit',done=0,data=? WHERE id=? AND task_id=''", string(encoded), entry.source)
			if e != nil {
				return false, e
			}
			n, e = changed.RowsAffected()
			if e != nil {
				return false, e
			}
			if n != 1 {
				return false, p.ErrConflict
			}
			return true, tx.Commit()
		}()
		if e != nil && first == nil {
			first = e
		}
		if progressed {
			return e
		}
	}
	return first
}
