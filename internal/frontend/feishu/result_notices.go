package feishu

import (
	"context"
	"encoding/json"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type resultNotice struct {
	Text    string
	Actions []noticeAction
}

var resultNoticeCatalog = map[string]resultNotice{
	"claude_context_limit":                    {Text: "上下文已满，请压缩后继续。", Actions: []noticeAction{{Label: "压缩上下文", Command: "/compact"}, {Label: "查看会话", Command: "/sessions"}}},
	"claude_compact_session_missing_no_input": {Text: "当前没有可压缩的会话。", Actions: []noticeAction{{Label: "查看会话", Command: "/sessions"}}},
	"antigravity_model_selection_invalid":     {Text: "Antigravity 拒绝了当前模型或思考强度。请重新选择模型，使用自动或该版本标明的强度。", Actions: []noticeAction{{Label: "选择模型", Command: "/models"}}},
	"antigravity_model_effort_conflict":       {Text: "所选 Antigravity 模型版本与指定的思考强度冲突。请重新选择模型，使用自动或该版本标明的强度。", Actions: []noticeAction{{Label: "选择模型", Command: "/models"}}},
}

func (f *Frontend) deliverResultNotice(ctx context.Context, d p.Delivery, task p.Task, source messageSource) (bool, error) {
	id := "result:" + d.ID
	if handled, err := f.sendNotice(ctx, id, task.Request.RequestID, d.Origin.Thread != ""); handled {
		return true, err
	}
	if d.Result == nil || d.State != p.Failed || (source != sourceSystem && source != sourceWarning && source != sourceError) || !f.config.CardActions || f.selectionSender == nil {
		return false, nil
	}
	view, ok := resultNoticeCatalog[d.Result.ErrorCode]
	if !ok {
		if text, known := executionDiagnostics[d.Result.ErrorCode]; known {
			if d.Result.ErrorCode == "provider_context_limit" {
				text = "请求超出模型上下文上限；原任务已结束，历史保留。请压缩上下文或选择新会话后继续。"
			}
			if d.Result.ErrorCode == "provider_rate_limited" {
				text = "模型服务限流，原任务已结束。请等待限流解除后再继续。"
			}
			view = resultNotice{Text: text + "\n诊断：" + d.Result.ErrorCode, Actions: []noticeAction{{Label: "查看任务", Command: "/ps"}, {Label: "选择模型", Command: "/models"}}}
			ok = true
		}
	}
	if !ok {
		for _, reason := range []string{"too_large", "too_many_pages", "active", "workspace_mismatch", "empty", "unavailable"} {
			if d.Result.ErrorCode == "session_history_"+reason+"_no_new_input" {
				view = resultNotice{Text: "历史会话暂时无法载入，原记录已保留。", Actions: []noticeAction{{Label: "查看会话", Command: "/sessions"}, {Label: "新建会话", Command: "/inherit new"}}}
				ok = true
				break
			}
		}
	}
	if !ok {
		return false, nil
	}
	view.Actions = append([]noticeAction(nil), view.Actions...)
	var actions []noticeAction
	for _, action := range view.Actions {
		if action.Command == "/compact" {
			if d.Result.NativeSession == "" {
				continue
			}
			action.Native = d.Result.NativeSession
		}
		actions = append(actions, action)
	}
	view.Actions = actions
	var attempted bool
	if err := f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_sent WHERE id=?)", p.Key(id, "0")[:32]).Scan(&attempted); err != nil {
		return false, err
	}
	if attempted {
		return false, nil
	}
	in := Inbound{Request: task.Request, Message: task.Request.RequestID}
	raw, _ := json.Marshal(noticeDraft{In: in, Actions: view.Actions})
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_notice_drafts(id,parent,data) VALUES(?,?,?) ON CONFLICT DO NOTHING", id, id, string(raw)); err != nil {
		return false, err
	}
	if err = f.freezeNotice(ctx, tx, id, id, in, replyMessage{Text: view.Text, Source: source}); err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return f.sendNotice(ctx, id, task.Request.RequestID, d.Origin.Thread != "")
}
