package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"sync/atomic"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type StatusSender func(context.Context, p.Task, string, string, int64) (string, error)

func renderTaskStatus(t p.Task, actions bool) string {
	phase := string(t.State)
	if t.Result != nil && t.Result.Phase != "" && t.Result.Phase != "unresponsive" && !t.State.Terminal() {
		phase = t.Result.Phase
	}
	labels := map[string]string{"provider_error": "模型请求异常", "queued": "排队中", "dispatching": "正在启动", "accepted": "已接收", "running": "运行中", "paused": "额度暂停", "authorization_required": "等待本机授权", "authorization_remote": "等待远程授权", "succeeded": "执行完成", "failed": "执行失败", "cancelled": "已停止", "unknown": "状态待核对"}
	title := labels[phase]
	if title == "" {
		title = phase
	}
	text := ""
	if t.State == p.Queued {
		text = "等待执行。"
	}
	if t.State.Terminal() {
		text = ""
	}
	if t.State == p.Unknown {
		text = "执行状态尚未确认，请先核对，避免重复执行。"
	}
	if t.Result != nil && t.Result.Phase == "paused" {
		text = pauseNotice(t.Result.ErrorCode)
	}
	if t.Result != nil && t.Result.ErrorCode != "" && !t.State.Terminal() {
		if explanation, ok := executionDiagnostics[t.Result.ErrorCode]; ok {
			text = explanation + "\n诊断：" + t.Result.ErrorCode + "\n任务：" + t.ID
		}
	}
	if t.Result != nil && t.Result.ErrorCode == "antigravity_quota_exhausted" {
		title = "额度不足"
		text = "Antigravity 免费额度已用尽；等待上游重置或升级账户。"
	}
	if !t.State.Terminal() && !actions {
		text += "\n可直接要求停止任务。"
	}
	var card map[string]any
	_ = json.Unmarshal([]byte(renderCard(text, 2)), &card)
	if text == "" {
		card["elements"] = []any{}
	}
	card["config"] = map[string]bool{"update_multi": true}
	if !t.State.Terminal() && actions {
		buttons := []any{map[string]any{"tag": "button", "text": map[string]string{"tag": "plain_text", "content": "停止"}, "type": "default", "value": map[string]any{"hb_action": "stop", "task": t.ID, "attempt": t.Attempt}}}
		if t.Result != nil && t.Result.Phase == "paused" {
			buttons = []any{map[string]any{"tag": "button", "type": "default", "text": map[string]string{"tag": "plain_text", "content": "尝试继续"}, "value": map[string]string{"hb_action": "resume", "task": t.ID, "attempt": t.Attempt}}, map[string]any{"tag": "button", "type": "default", "text": map[string]string{"tag": "plain_text", "content": "取消任务"}, "value": map[string]string{"hb_action": "cancel", "task": t.ID, "attempt": t.Attempt}}}
		}
		if t.State == p.Unknown || phase == "provider_error" {
			buttons = append(buttons, map[string]any{"tag": "button", "type": "default", "text": map[string]string{"tag": "plain_text", "content": "核对状态"}, "value": map[string]string{"hb_action": "recover", "task": t.ID, "attempt": t.Attempt}})
		}
		card["elements"] = append(card["elements"].([]any), compactActions(buttons))
	}
	source := sourceSystem
	if t.State == p.Failed {
		source = sourceError
	}
	if phase == "provider_error" || t.State == p.Unknown || t.State == p.Cancelled || (t.Result != nil && t.Result.Phase == "paused") || (t.Result != nil && t.Result.ErrorCode == "antigravity_quota_exhausted") {
		source = sourceWarning
	}
	applyPanel(card, source, title)
	raw, _ := json.Marshal(card)
	return string(raw)
}

func statusSender(send sdkReply, patch sdkPatch, actions bool) StatusSender {
	return func(ctx context.Context, t p.Task, message, uuid string, expires int64) (string, error) {
		raw := renderTaskStatus(t, actions)
		ctx = context.WithValue(ctx, peerSendKey{}, new(atomic.Int32))
		if message == "" {
			resp, e := send(ctx, im.NewReplyMessageReqBuilder().MessageId(t.Request.RequestID).Body(im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(string(raw)).Uuid(uuid).ReplyInThread(t.Request.Origin.Thread != "").Build()).Build())
			if e != nil {
				return "", safeChannelError(e)
			}
			if resp != nil && !resp.Success() {
				return "", safeChannelError(&resp.CodeError)
			}
			if resp == nil || !resp.Success() || resp.Data == nil || value(resp.Data.MessageId) == "" {
				return "", p.ErrUnavailable
			}
			return value(resp.Data.MessageId), nil
		}
		resp, e := patch(ctx, im.NewPatchMessageReqBuilder().MessageId(message).Body(im.NewPatchMessageReqBodyBuilder().Content(string(raw)).Build()).Build())
		if e != nil {
			return "", safeChannelError(e)
		}
		if resp != nil && !resp.Success() {
			return "", safeChannelError(&resp.CodeError)
		}
		if resp == nil {
			return "", p.ErrUnavailable
		}
		return message, nil
	}
}
func (f *Frontend) openStatus(ctx context.Context) error {
	_, e := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_task_views(task_id TEXT PRIMARY KEY,message TEXT NOT NULL DEFAULT '',state TEXT NOT NULL DEFAULT 'new',sequence BIGINT NOT NULL DEFAULT -1,updated BIGINT NOT NULL DEFAULT 0,expires BIGINT NOT NULL,done INTEGER NOT NULL DEFAULT 0,data TEXT NOT NULL); UPDATE hb_feishu_task_views SET state='unknown' WHERE state='sending';`)
	if e != nil {
		return e
	}
	_, e = f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_lifecycle(task_id TEXT PRIMARY KEY,sequence BIGINT NOT NULL,paused INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS hb_feishu_model_progress(task_id TEXT PRIMARY KEY,attempt TEXT NOT NULL,digest TEXT NOT NULL);`)
	return e
}
func (f *Frontend) trackTask(ctx context.Context, t p.Task) error {
	raw, _ := json.Marshal(t)
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	res, e := tx.ExecContext(ctx, "INSERT INTO hb_feishu_task_views(task_id,expires,data) VALUES(?,?,?) ON CONFLICT DO NOTHING", t.ID, time.Now().Add(24*time.Hour).UnixMilli(), string(raw))
	if e != nil {
		return e
	}
	if n, e := res.RowsAffected(); e != nil {
		return e
	} else if n > 0 {
		if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_lifecycle(task_id,sequence,paused) VALUES(?,0,0) ON CONFLICT DO NOTHING", t.ID); e != nil {
			return e
		}
	}
	return tx.Commit()
}
func (f *Frontend) ProgressOnce(ctx context.Context) error {
	if f.status == nil {
		return nil
	}
	rows, e := f.db.QueryContext(ctx, "SELECT rowid,task_id,message,state,sequence,updated,expires,data FROM hb_feishu_task_views WHERE done=0 ORDER BY CASE WHEN rowid>? THEN 0 ELSE 1 END,rowid LIMIT 32", f.progressCursor.Load())
	if e != nil {
		return e
	}
	type item struct {
		id, message, state, data            string
		sequence, updated, expires, ordinal int64
	}
	var list []item
	for rows.Next() {
		var v item
		if rows.Scan(&v.ordinal, &v.id, &v.message, &v.state, &v.sequence, &v.updated, &v.expires, &v.data) != nil {
			rows.Close()
			return p.ErrUnavailable
		}
		list = append(list, v)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	var first error
	for _, v := range list {
		f.progressCursor.Store(v.ordinal)
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		t, e := f.client.Get(readCtx, v.id)
		cancel()
		if e != nil {
			if first == nil {
				first = e
			}
			continue
		}
		if !f.authorized(t.Request) {
			_, _ = f.db.ExecContext(ctx, "UPDATE hb_feishu_task_views SET done=1 WHERE task_id=?", v.id)
			continue
		}
		var previous p.Task
		if json.Unmarshal([]byte(v.data), &previous) != nil || t.ID != v.id || p.Fingerprint(previous.Request) != p.Fingerprint(t.Request) || previous.Attempt != "" && previous.Attempt != t.Attempt {
			if first == nil {
				first = p.ErrForbidden
			}
			continue
		}
		if !t.Created.IsZero() && time.Since(t.Created) >= 2*time.Minute && (t.State == p.Queued || t.State == p.Dispatching || t.State == p.Accepted) {
			if e := f.queueWaitNotice(ctx, t); e != nil && first == nil {
				first = e
			}
		}
		caughtUp, lifecycleErr := f.collectLifecycle(ctx, t, previous)
		if lifecycleErr != nil && first == nil {
			first = lifecycleErr
		}
		if t.State.Terminal() {
			if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_supplements SET state='stale',dirty=1 WHERE state='waiting' AND json_extract(data,'$.task.id')=? AND json_extract(data,'$.task.attempt')=?", t.ID, t.Attempt); e != nil {
				if first == nil {
					first = e
				}
				continue
			}
		}
		if v.state == "unknown" {
			if t.State.Terminal() && caughtUp {
				_, _ = f.db.ExecContext(ctx, "UPDATE hb_feishu_task_views SET done=1 WHERE task_id=?", v.id)
			}
			continue
		}
		now := time.Now().UnixMilli()
		current, _ := json.Marshal(t)
		unchanged := v.message != "" && renderTaskStatus(previous, true) == renderTaskStatus(t, true)
		if unchanged || (v.message == "" && t.State == p.Succeeded) {
			done := 0
			if t.State.Terminal() && caughtUp {
				done = 1
			}
			if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_task_views SET sequence=?,updated=?,done=?,data=? WHERE task_id=?", t.Sequence, now, done, string(current), v.id); e != nil && first == nil {
				first = e
			}
			continue
		}
		if v.message == "" {
			if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_task_views SET state='sending' WHERE task_id=?", v.id); e != nil {
				if first == nil {
					first = e
				}
				continue
			}
		}
		message, e := f.status(ctx, t, v.message, p.Key("task-status", t.ID)[:32], v.expires)
		if e != nil {
			if v.message == "" {
				_, _ = f.db.ExecContext(ctx, "UPDATE hb_feishu_task_views SET state='unknown' WHERE task_id=?", v.id)
			}
			if first == nil {
				first = e
			}
			continue
		}
		done := 0
		if t.State.Terminal() && caughtUp {
			done = 1
		}
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_task_views SET message=?,state='known',sequence=?,updated=?,done=?,data=? WHERE task_id=?", message, t.Sequence, now, done, string(current), v.id); e != nil && first == nil {
			first = e
		}
	}
	return first
}
func (f *Frontend) AcceptCard(ctx context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	toast := func(text string) (*callback.CardActionTriggerResponse, error) {
		return &callback.CardActionTriggerResponse{Toast: &callback.Toast{Type: "info", Content: text}}, nil
	}
	if event == nil || event.EventV2Base == nil || event.EventV2Base.Header == nil || event.EventV2Base.Header.AppID != f.config.AppID || event.Event == nil || event.Event.Operator == nil || event.Event.Action == nil || event.Event.Context == nil {
		return toast("操作来源无法核对，未执行。")
	}
	if action, _ := event.Event.Action.Value["hb_action"].(string); action == "notice_control" {
		return f.acceptNoticeCard(ctx, event)
	}
	if action, _ := event.Event.Action.Value["hb_action"].(string); action == "session_choice" {
		return f.acceptSessionCard(ctx, event)
	}
	if action, _ := event.Event.Action.Value["hb_action"].(string); action == "supplement_choice" {
		return f.acceptSupplementCard(ctx, event)
	}
	a := event.Event.Action
	task, _ := a.Value["task"].(string)
	attempt, _ := a.Value["attempt"].(string)
	action, _ := a.Value["hb_action"].(string)
	if task == "" || attempt == "" || action != "stop" && action != "steer" && action != "resume" && action != "cancel" && action != "recover" {
		return toast("无效操作，未执行。")
	}
	var raw, message string
	var expires int64
	e := f.db.QueryRowContext(ctx, "SELECT data,message,expires FROM hb_feishu_task_views WHERE task_id=?", task).Scan(&raw, &message, &expires)
	if errors.Is(e, sql.ErrNoRows) {
		return toast("卡片已失效。")
	}
	if e != nil {
		return nil, e
	}
	var t p.Task
	if json.Unmarshal([]byte(raw), &t) != nil {
		return nil, p.ErrUnavailable
	}
	operator := event.Event.Operator
	c := event.Event.Context
	if message == "" || message != c.OpenMessageID || c.OpenChatID != t.Request.Origin.Chat || t.Attempt != attempt || operator.OpenID != t.Request.Origin.Actor || value(operator.TenantKey) != t.Request.Origin.Tenant || time.Now().UnixMilli() > expires || !f.authorized(t.Request) {
		return toast("当前用户、窗口或卡片未获操作权限。")
	}
	if action == "steer" {
		return toast("请先发送补充内容，再点击该消息上的调整按钮。")
	}
	in := Inbound{Silent: true, Request: t.Request, Text: "/" + action + " " + task, Message: t.Request.RequestID, Command: "/" + action, Task: task, ControlTargets: map[string]controlTarget{action: {Known: true, ID: t.ID, Attempt: t.Attempt}}}
	if action == "recover" {
		in.Silent = false
		in.Text = "/recover reconcile " + task
		in.Command = "/recover"
		in.ControlTargets = nil
	}
	encoded, _ := json.Marshal(in)
	id := p.Key("card-stop", event.EventV2Base.Header.EventID, message, task)
	if action != "stop" {
		id = p.Key("card-control", action, event.EventV2Base.Header.EventID, message, task)
	}
	if _, e = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_ingress(id,kind,data) VALUES(?,'control',?) ON CONFLICT DO NOTHING", id, string(encoded)); e != nil {
		return nil, e
	}
	return toast("已收到。")
}

func (f *Frontend) queueWaitNotice(ctx context.Context, t p.Task) error {
	text := "任务已等待超过两分钟，目前仍在排队。请检查前序任务、工程占用和节点状态；本请求不会重复提交。"
	if t.State != p.Queued {
		text = "任务已提交超过两分钟，目前处于派发或已接收状态，尚未得到运行进展。请检查节点状态或核对原任务；本请求不会重复提交。"
	}
	text += "\n任务：" + t.ID
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = f.queueNotice(ctx, tx, "queue-wait:"+p.Key(t.ID, t.Attempt), Inbound{Request: t.Request, Message: t.Request.RequestID}, text, sourceWarning, noticeAction{Label: "查看任务", Command: "/ps"}, noticeAction{Label: "恢复检查", Command: "/recover"}); err != nil {
		return err
	}
	return tx.Commit()
}
