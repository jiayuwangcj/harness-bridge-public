package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type recoveryReceiptKey struct{}

type recoveryAction func(context.Context, string, Inbound, []string) error

func (f *Frontend) recoverControl(ctx context.Context, id string, in Inbound, args []string) error {
	ctx = context.WithValue(ctx, recoveryReceiptKey{}, true)
	actions := map[string]recoveryAction{
		"stream":    f.recoverStream,
		"reconcile": f.recoverExecution,
		"delivery":  f.recoverDelivery,
		"receipts":  f.recoverReceipts,
		"new":       f.recoverNew,
	}
	if len(args) == 0 {
		return f.inspectRecovery(ctx, id, in)
	}
	action := actions[args[0]]
	if action == nil {
		return f.reject(ctx, id, in, "恢复入口：/recover；/recover reconcile 任务ID；/recover delivery 任务ID；/recover receipts；/recover new。")
	}
	return action(ctx, id, in, args[1:])
}
func (f *Frontend) inspectRecovery(ctx context.Context, id string, in Inbound) error {
	lines := []string{"恢复选项："}
	actions := []noticeAction{{Label: "重新查询", Command: "/recover"}}
	raw, err := f.agentOperation(ctx, id, in, "ps", map[string]any{})
	if err != nil {
		lines = append(lines, "暂时无法连接执行节点。")
	} else {
		var tasks []p.Task
		if json.Unmarshal(raw, &tasks) != nil {
			return p.ErrUnavailable
		}
		for _, task := range tasks {
			if !task.State.Terminal() {
				lines = append(lines, "任务状态："+string(task.State))
				if sessionScope(task.Request) == sessionScope(in.Request) && len(actions) < 24 {
					actions = append(actions, noticeAction{Label: "核对任务", Command: "/recover reconcile " + task.ID, Task: task.ID, Attempt: task.Attempt})
				}
			}
		}
		if len(lines) == 1 {
			lines = append(lines, "当前没有活动任务。")
		}
	}
	rawOrigin, _ := json.Marshal(in.Request.Origin)
	var receipts, uncertain int
	if err := f.db.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_receipts WHERE done=0 AND json_extract(request,'$.origin')=json(?)", string(rawOrigin)).Scan(&receipts); err != nil {
		return err
	}
	if err := f.db.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_ingress i JOIN hb_feishu_dialogue d ON d.id=i.id WHERE i.done=1 AND d.state IN ('planning','applying','failed') AND json_extract(i.data,'$.request.origin')=json(?)", string(rawOrigin)).Scan(&uncertain); err != nil {
		return err
	}
	if receipts > 0 {
		lines = append(lines, fmt.Sprintf("待投递回复：%d。", receipts))
		actions = append(actions, noticeAction{Label: "恢复回复", Command: "/recover receipts"})
	}
	if uncertain > 0 {
		lines = append(lines, fmt.Sprintf("待核对管理调用：%d。", uncertain))
	}
	if in.Request.WorkspacePath != "" {
		actions = append(actions, noticeAction{Label: "查看会话", Command: "/sessions"}, noticeAction{Label: "新建会话", Command: "/inherit new"})
	}
	previewLines, previewActions, err := f.streamRecoveryChoices(ctx, in)
	if err != nil {
		return err
	}
	lines = append(lines, previewLines...)
	actions = append(actions, previewActions...)
	return f.finishChoices(ctx, id, in, strings.Join(lines, "\n"), actions...)
}
func (f *Frontend) recoverExecution(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) != 1 {
		return f.reject(ctx, id, in, "请指定需要核对的原任务 ID。")
	}
	raw, err := f.agentOperation(ctx, id, in, "reconcile", map[string]string{"task": args[0]})
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	text, err := renderAgentResponse("reconcile", raw)
	if err != nil {
		return err
	}
	return f.finish(ctx, id, in, text)
}
func (f *Frontend) recoverDelivery(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) != 1 {
		return f.reject(ctx, id, in, "请指定已结束、需要恢复结果投递的原任务 ID。")
	}
	task, err := f.client.Get(ctx, args[0])
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	r := task.Request
	if r.Origin != in.Request.Origin || r.Target != in.Request.Target || r.Workspace != in.Request.Workspace || r.Session != in.Request.Session {
		return f.agentError(ctx, id, in, p.ErrForbidden)
	}
	if !task.State.Terminal() {
		return f.reject(ctx, id, in, "原任务尚未确认结束；请先核对执行状态，未重跑任务。")
	}
	queue, err := f.client.Deliveries(ctx)
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	for _, delivery := range queue {
		if delivery.TaskID != task.ID || delivery.Origin != r.Origin {
			continue
		}
		if err := f.Deliver(ctx, delivery); err != nil {
			return f.reject(ctx, id, in, "投递结果待核对，未重复执行。")
		}
		if err := f.client.AckDelivery(ctx, delivery.ID); err != nil {
			return f.reject(ctx, id, in, "结果已发送，队列确认待恢复。")
		}
		return f.finish(ctx, id, in, "原结果已送达。")
	}
	return f.finish(ctx, id, in, "没有待投递结果。")
}
func (f *Frontend) recoverReceipts(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) != 0 {
		return f.agentError(ctx, id, in, p.ErrInvalid)
	}
	if err := f.receiptOnce(ctx, &in.Request.Origin); err != nil {
		return f.reject(ctx, id, in, "本窗口的旧回复仍有投递未确认；未重新调用模型或工具。新的恢复回复独立投递。")
	}
	return f.finish(ctx, id, in, "回复队列已检查。")
}
func (f *Frontend) recoverNew(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) != 0 {
		return f.agentError(ctx, id, in, p.ErrInvalid)
	}
	return f.selectFreshSession(ctx, id, in)
}
