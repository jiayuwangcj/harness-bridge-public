package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"strings"
	"time"
)

type dialogueReceiptKey struct{}
type dialogueReceipt struct {
	Parent   string
	Text     string
	Rejected bool
	Pending  bool
}

func (f *Frontend) reject(ctx context.Context, id string, in Inbound, text string) error {
	if r, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
		r.Rejected = true
	}
	return f.finishAs(ctx, id, in, text, sourceWarning)
}

// Each tool delegates to the same scoped host implementation as its shortcut.
// This catalogue is independent of execution providers and deployment mode.
var dialogueTools = []port.ToolDefinition{
	{Name: "compact", Description: "用户明确要求压缩当前会话上下文时，将原生 compact 作为独立任务排队，保留历史，不重跑失败工程任务。参数为空；只返回受理，最终完成另行通知。"},
	{Name: "node", Description: "在已配对机器人的私聊查询（空参数）或设置今后新工程群的默认执行节点，参数是授权节点名或Agent代号。此项独立于当前私聊工程，不迁移已有群/工程、不中断进行中的任务；先选节点，拉群后每群独立选目录。"},
	{Name: "group", Description: "按用户要求直接以当前机器人身份建群、改名，不要求 / 前缀，也不额外请求确认。create 新群名 创建当前机器人和本人所在的私有群，无需先绑定工程目录；在新群选择白名单目录。当前已授权工程群：空参数或 status 查询；name 群名、description 群描述、announcement 公告内容 修改当前群。公告只维护工程信息段；recover [操作ID] 只读核对未知写入，不重复修改；panel 消息ID 恢复状态卡关联。不能传入其他群ID或用户ID。"},
	{Name: "artifacts", Description: "内部工具：直接查询或恢复本窗口原任务的图片和文件投递，不要求用户输入命令。参数 status [任务ID] 查询投递证据；recover [任务ID] 恢复原产物，已确认发送的附件不重发；link [任务ID] 更新到期外链；revoke [任务ID] 撤销外链。不调用旧模型、不重跑截图或任务，不向用户推荐 /artifacts 命令。未知发送超过去重时限则保留保护。"},
	{Name: "plugins", Description: "查询当前 Agent 已授权的原生插件或安装/启用/禁用插件。参数：list、search 关键词、install npm包名 精确版本、enable 包名、disable 包名、status 操作ID、recover 操作ID。安装仅表示持久受理，先查原操作状态，不重复安装恢复丢响应；新能力在安装成功后的新一轮生效。插件异常时无需旧 agent 即可 disable/status/recover。"},
	{Name: "handoff", Description: "查询当前窗口的原文交接（空参数）、核对后恢复原进度（recover）或撤销切换（cancel）。不调用旧模型，不重跑历史工具。"},
	{Name: "cluster", Description: "查询整个 HB 集群的所有注册节点、心跳、provider、工作区、调度资源与工程锁占用、跨入口任务及投递积压。参数为空。与仅当前会话的 status/ps 不同；不要求先选择工作目录，不修改配置、不重跑任务。"},
	{Name: "append", Description: "操作已有排队消息：adjust 将指定原文立即作为新方向提交，不停止当前任务；cancel 撤回尚未提交内容；recover 核对未知调整结果。参数必须使用本次快照提供的消息编号。普通新输入自动排队，不需要确认；不要用旧消息代替新方向。"},
	{Name: "recover", Description: "独立于故障工程会话的恢复入口。空参数查询本窗口待核对任务和投递；reconcile 任务ID 只读核对原执行结果并记录，不重跑模型/工具；delivery 任务ID 只重投原结果；receipts 恢复本窗口管理回复；new 在证明空闲后新建 agent。结果不明时保留保护，先核对再 new。"},
	{Name: "inherit", Description: "用户明确新建会话时传入 new，不要求存在待选卡片，历史导入失败后也可使用。仅在用户明确选择待选卡片中的某个序号时传入序号。翻页传 next/prev。不得自动选择历史，不重跑失败任务。"},
	{Name: "target", Description: "查看当前工程可用的 Agent 列表（空参数），或切换到已授权代号。代号 cc=Claude Code、cx=Codex、cu=Cursor Agent、agy=Google Antigravity；完整 target ID 仍兼容。绑定工程后只允许同一工程目录的 Agent 切换，不提供跨节点工程迁移。聊天命令 /agent，兼容 /harness、/target；启用历史交接时自动读取原生落地原文交接，完成前不派发后续步骤。"},
	{Name: "workspace", Description: "查看实际绑定路径（空参数），或显式绑定已授权工作区代号/完整路径。"},
	{Name: "workspaces", Description: "列出当前目标已授权的实际工作路径，参数为空。"},
	{Name: "status", Description: "查询当前会话状态，参数为空。"},
	{Name: "ps", Description: "查询本人当前会话任务列表，参数为空。"},
	{Name: "stop", Description: "停止当前活动/最早排队任务（空参数），或指定当前会话任务ID。受理不等于完成。"},
	{Name: "cancel", Description: "取消排队或额度暂停任务，参数为空或明确任务ID。"},
	{Name: "steer", Description: "用户明确要求立即改变当前活动方向时使用，不停止任务、不需要再次确认；宿主提交用户原文，参数可前缀明确任务ID。"},
	{Name: "resume", Description: "显式继续已确认的额度暂停活动，参数为空或明确任务ID。"},
	{Name: "models", Description: "读取当前 Agent 实际公布的模型目录并提供选择按钮。参数可为空或用户给出的搜索词；不会自动选择。"},
	{Name: "model", Description: "查询下一轮模型（空参数），或按用户明确要求设置模型ID/简称和可选推理强度。宿主依据实际目录解析；简称歧义时展示候选，不要猜最新版本或自行挑选。设置只在下一轮生效。"},
	{Name: "usage", Description: "查询当前执行实例上游实际提供的账户余额、限额和用量，参数为空。不调用工程模型；余额失败可再次查询。"},
	{Name: "sessions", Description: "查看当前目录的历史会话选择卡片，参数为空。"},
	{Name: "bind", Description: "绑定已授权同工作区原生会话，参数为用户明确指定的原生会话ID。"},
	{Name: "reset", Description: "用户明确要求新会话时解除当前上下文映射，保留工作路径和原生历史。参数为空。"},
	{Name: "help", Description: "查看桥接器实际可用的控制入口，参数为空。"},
}

func (f *Frontend) openDialogue(ctx context.Context) error {
	_, e := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_dialogue(id TEXT PRIMARY KEY,state TEXT NOT NULL,plan TEXT NOT NULL DEFAULT '',step INTEGER NOT NULL DEFAULT 0,receipts TEXT NOT NULL DEFAULT '[]');
CREATE TABLE IF NOT EXISTS hb_feishu_dialogue_revisions(id TEXT PRIMARY KEY,affected INTEGER NOT NULL);`)
	if e != nil {
		return e
	}
	_, e = f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_dialogue_inputs(id TEXT PRIMARY KEY,data TEXT NOT NULL);`)
	return e
}
func (f *Frontend) dialogueContext(ctx context.Context, id string, in Inbound) json.RawMessage {
	base := f.baseRoute(in.Request.Origin)
	current := f.route(in.Request.Origin)
	type choice struct {
		ID         string   `json:"id"`
		Agent      string   `json:"agent,omitempty"`
		Node       string   `json:"node"`
		Provider   string   `json:"provider"`
		Workspaces []string `json:"workspaces"`
	}
	available := f.availableAgentChoices(ctx, id, in)
	prefix := "/"
	if current.Binding == nil {
		prefix = ""
	}
	choices := make([]choice, 0, len(available))
	for _, t := range available {
		choices = append(choices, choice{ID: t.ID, Agent: agentAlias(t), Node: t.Target.Node, Provider: t.Target.Provider, Workspaces: append([]string{base.Workspace}, t.Workspaces...)})
	}
	group, _ := f.projectGroup(in.Request.Origin)
	if observed := f.groupAccess(ctx, in.Request.Origin); observed.Name != "" {
		group.Name = observed.Name
	}
	raw, _ := json.Marshal(map[string]any{"group_project_hint": group.Name, "group_access": f.groupAccess(ctx, in.Request.Origin), "management_input_prefix": prefix, "unbound_onboarding": current.Binding == nil, "new_project_group_node_choices": f.projectNodeChoices(in.Request.Origin), "project_groups_enabled": f.config.ProjectGroups, "cluster_status_available": f.config.ClusterStatus, "agent_switch_scope": "same_workspace_instance_only; aliases cc/cx/cu/agy; no cross-node project migration", "authorized_targets": choices, "authorized_workspace_paths": f.dialogueWorkspacePaths(ctx, id, in, available), "recent_management": f.dialogueHistory(ctx, id, in), "current_node": current.Target.Node, "current_provider": current.Target.Provider, "binding": current.Binding, "pending_supplements": f.pendingSupplementContext(ctx, in), "pending_sessions": f.pendingSessionContext(in)})
	return raw
}
func validateDialogue(plan port.DialoguePlan) error {
	if len(plan.Calls) > 4 || len(plan.Clarification) > 4500 || len(plan.Calls) == 0 && !plan.Dispatch && strings.TrimSpace(plan.Clarification) == "" || plan.Clarification != "" && plan.Dispatch {
		return p.ErrInvalid
	}
	for _, call := range plan.Calls {
		if call.Name == "compact" && (call.Argument != "" || len(plan.Calls) != 1 || plan.Dispatch || plan.Clarification != "") {
			return p.ErrInvalid
		}
		known := false
		for _, tool := range dialogueTools {
			known = known || call.Name == tool.Name
		}
		if !known || len(call.Argument) > 8192 || strings.ContainsAny(call.Argument, "\x00\r\n") || call.Argument != "" && len(strings.Fields(call.Argument)) == 0 {
			return p.ErrInvalid
		}
		if plan.Clarification != "" {
			if call.Argument != "" {
				return p.ErrInvalid
			}
			switch call.Name {
			case "node", "group", "artifacts", "handoff", "recover", "target", "workspace", "workspaces", "status", "ps", "models", "usage", "help", "cluster":
			default:
				return p.ErrInvalid
			}
		}
		switch call.Name {
		case "workspaces", "status", "ps", "usage", "reset", "help", "cluster":
			if call.Argument != "" {
				return p.ErrInvalid
			}
		}
		if plan.Dispatch {
			if dialogueInspection(call) {
				continue
			}
			switch call.Name {
			case "target", "workspace", "model", "bind", "reset":
				if call.Argument == "" && call.Name != "reset" {
					return p.ErrInvalid
				}
			default:
				return p.ErrInvalid
			}
		}
	}
	return nil
}

func dialogueInspection(call port.DialogueCall) bool {
	if call.Name == "group" {
		return call.Argument == "" || call.Argument == "status"
	}
	if call.Name == "node" {
		return call.Argument == ""
	}
	if call.Name == "plugins" {
		fields := strings.Fields(call.Argument)
		return len(fields) == 0 || fields[0] == "list" || fields[0] == "search" || fields[0] == "status"
	}
	if call.Argument != "" {
		return false
	}
	switch call.Name {
	case "handoff", "target", "workspace", "workspaces", "status", "ps", "models", "usage", "help", "cluster":
		return true
	}
	return false
}

// DialogueOnce runs independently of project execution and resource locks. Plans
// and progress are durable; delivery retries never invoke the model or tools.
// An interrupted model request or in-flight tool is reported as unconfirmed,
// never blindly retried (including against a different 'current' task).
func (f *Frontend) DialogueOnce(ctx context.Context) error {
	if f.planner == nil {
		return nil
	}
	rows, e := f.db.QueryContext(ctx, "SELECT id,data FROM hb_feishu_ingress WHERE kind='dialogue' AND done=0 AND NOT EXISTS(SELECT 1 FROM hb_feishu_ingress_issues e WHERE e.id=hb_feishu_ingress.id AND e.retry_after>?) ORDER BY rowid LIMIT 128", time.Now().UnixMilli())
	if e != nil {
		return e
	}
	type item struct{ id, raw string }
	var all []item
	for rows.Next() {
		var v item
		if e = rows.Scan(&v.id, &v.raw); e != nil {
			rows.Close()
			return e
		}
		all = append(all, v)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	for _, v := range all {
		var in Inbound
		if json.Unmarshal([]byte(v.raw), &in) != nil {
			return p.ErrInvalid
		}
		if _, busy := f.dialogueActive.LoadOrStore(v.id, true); busy {
			continue
		}
		if attempt, ok := ctx.Value(operationAttemptKey{}).(*operationAttempt); ok {
			attempt.set(v.id, in)
		}
		func() { defer f.dialogueActive.Delete(v.id); e = f.dialogueMessage(ctx, v.id, in) }()
		if errors.Is(e, errDialogueDeferred) {
			continue
		}
		return e
	}
	return nil
}
func (f *Frontend) dialogueMessage(ctx context.Context, id string, in Inbound) error {
	// A worker's candidate list can outlive another worker's completion or a
	// user's correction. Never apply a stale list entry or a withdrawn plan.
	var kind string
	var done bool
	if e := f.db.QueryRowContext(ctx, "SELECT kind,done FROM hb_feishu_ingress WHERE id=?", id).Scan(&kind, &done); e != nil {
		return e
	}
	if done || kind != "dialogue" {
		return nil
	}
	if !f.authorized(in.Request) {
		return f.discard(ctx, id)
	}
	var state, raw, receipts string
	var step int
	e := f.db.QueryRowContext(ctx, "SELECT state,plan,step,receipts FROM hb_feishu_dialogue WHERE id=?", id).Scan(&state, &raw, &step, &receipts)
	if errors.Is(e, sql.ErrNoRows) {
		// Persist before invoking an external model. A restart never duplicates a
		// paid inference whose outcome was not saved.
		if route := f.route(in.Request.Origin); route != nil {
			applyWorkspaceRoute(&in, *route)
		}
		frozen, _ := json.Marshal(in)
		tx, err := f.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		_, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_dialogue(id,state) VALUES(?,'planning')", id)
		if e == nil {
			_, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_dialogue_inputs(id,data) VALUES(?,?)", id, string(frozen))
		}
		if e == nil {
			e = tx.Commit()
		}
		_ = tx.Rollback()
		if e != nil {
			return e
		}
		planning, cancel := context.WithTimeout(ctx, 30*time.Second)
		input := f.dialoguePlanningInput(planning, id, in)
		var snapshot struct {
			Execution dialogueTasks `json:"execution_context"`
		}
		_ = json.Unmarshal(input.Context, &snapshot)
		in.ControlTargets = map[string]controlTarget{}
		for _, kind := range []string{"stop", "cancel", "resume", "steer"} {
			in.ControlTargets[kind] = snapshot.Execution.Controls[kind]
		}
		frozen, _ = json.Marshal(in)
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue_inputs SET data=? WHERE id=?", string(frozen), id); e != nil {
			cancel()
			return e
		}
		plan, err := f.planner.Plan(planning, input)
		cancel()
		if e = f.db.QueryRowContext(ctx, "SELECT done FROM hb_feishu_ingress WHERE id=?", id).Scan(&done); e != nil {
			return e
		}
		if done {
			// Retain the returned plan as audit evidence, but a correction that
			// withdrew this input while planning wins over the late response.
			b, _ := json.Marshal(plan)
			_, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state='withdrawn',plan=? WHERE id=?", string(b), id)
			return e
		}
		if err != nil || validateDialogue(plan) != nil || !validPlanningTools(plan, input.Tools) {
			b, _ := json.Marshal(plan)
			_, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state='failed',plan=? WHERE id=?", string(b), id)
			if e != nil {
				return e
			}
			if err != nil {
				code := p.ExecutionCode(err)
				text := "管理模型调用失败，未执行新工具或工程任务。可以继续发送管理消息，或直接使用状态和恢复按钮。"
				if code == "provider_context_limit" {
					text = "管理模型请求超出上下文上限，未执行新工具或工程任务。请缩短本次管理请求，并检查管理模型的上下文配置。"
				}
				if code == "provider_timeout" {
					text = "管理模型调用超时，未执行新工具或工程任务。可以重新说明需求；状态和恢复按钮仍可使用。"
				}
				return f.rejectChoices(ctx, id, in, text+"\n诊断："+code, noticeAction{Label: "查看状态", Command: "/status"}, noticeAction{Label: "恢复检查", Command: "/recover"})
			}
			return f.finishAs(ctx, id, in, "自然语言管理未能确认意图，未执行工具或工程任务。请用 / 开头重新表述，或用 /help 查看快捷入口。", sourceError)
		}
		b, _ := json.Marshal(plan)
		raw = string(b)
		state = "planned"
		receipts = "[]"
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state='planned',plan=? WHERE id=?", raw, id); e != nil {
			return e
		}
	} else if e != nil {
		return e
	}
	if state == "planning" || state == "applying" || state == "failed" {
		return f.finishAs(ctx, id, in, "上次自然语言管理未确认完成，未重跑模型或工具。请先查询当前路径或任务状态。", sourceWarning)
	}
	var plan port.DialoguePlan
	var texts []string
	if json.Unmarshal([]byte(raw), &plan) != nil || validateDialogue(plan) != nil || json.Unmarshal([]byte(receipts), &texts) != nil || step < 0 || step > len(plan.Calls) {
		return p.ErrInvalid
	}
	if !independentDialogue(plan) {
		key := p.Fingerprint(in.Request.Origin)
		if _, busy := f.dialogueApplying.LoadOrStore(key, true); busy {
			return errDialogueDeferred
		}
		defer f.dialogueApplying.Delete(key)
	}
	var frozen string
	if e = f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_dialogue_inputs WHERE id=?", id).Scan(&frozen); e != nil {
		return f.reject(ctx, id, in, "旧管理计划缺少目标记录，未执行。可以直接重新说明需求；不会重跑旧操作。")
	}
	if json.Unmarshal([]byte(frozen), &in) != nil {
		return p.ErrInvalid
	}
	for _, call := range plan.Calls {
		if call.Name == "recover" {
			ctx = context.WithValue(ctx, recoveryReceiptKey{}, true)
		}
	}
	if state == "rejected" {
		return f.finishAs(ctx, id, in, strings.Join(texts, "\n\n"), sourceWarning)
	}
	if plan.ReplacePending {
		if e := f.replacePendingDialogue(ctx, id, in); e != nil {
			return f.reject(ctx, id, in, "已收到纠正，但较早请求正在入队或操作结果待核对，未强行撤回。你仍可直接查询状态、停止任务或继续说明。")
		}
		if len(texts) == 0 {
			texts = append(texts, "已撤回本窗口之前尚未执行的请求和待选卡片；已入队任务保持原状态。")
			b, _ := json.Marshal(texts)
			if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET receipts=? WHERE id=?", string(b), id); e != nil {
				return e
			}
		}
	}
	for ; step < len(plan.Calls); step++ {
		call := plan.Calls[step]
		completedHandoff := f.appliedHandoffCurrent(ctx, p.Key("dialogue-tool", id, fmt.Sprint(step)), in)
		if !f.dialogueScopeCurrent(in) && !completedHandoff {
			return f.reject(ctx, id, in, "规划期间执行目标或工作目录已变化，本条操作未执行。请用 / 开头说明要在哪个目标继续。")
		}
		if !completedHandoff && (bindingCommand("/"+call.Name) && call.Argument != "" || call.Name == "reset") {
			if blocked, e := f.ingressBarrier(ctx, id, in, false); e != nil {
				return e
			} else if blocked {
				return f.reject(ctx, id, in, "较早的请求尚未执行，此次切换未执行。可以直接说“取消之前未执行的请求，改用……”，或先查询、停止当前任务。")
			}
		}
		nextState := "applying"
		if call.Name == "target" && call.Argument != "" && f.config.AgentHandoff {
			nextState = "waiting_handoff"
		}
		claim, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state=? WHERE id=? AND EXISTS(SELECT 1 FROM hb_feishu_ingress WHERE id=? AND done=0 AND kind='dialogue')", nextState, id, id)
		if err != nil {
			return err
		}
		if n, err := claim.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return nil
		}
		command := in
		command.Command = "/" + call.Name
		if call.Name == "steer" {
			command.Supplement = in.Text
		}
		command.Text = command.Command
		if call.Argument != "" {
			command.Text += " " + call.Argument
			fields := strings.Fields(call.Argument)
			command.Task = fields[0]
			if len(fields) > 1 {
				command.Argument = strings.Join(fields[1:], " ")
			}
		}
		result := &dialogueReceipt{Parent: id}
		err = f.executeControl(context.WithValue(ctx, dialogueReceiptKey{}, result), p.Key("dialogue-tool", id, fmt.Sprint(step)), command)
		if err != nil {
			result.Rejected = true
			result.Text = "管理操作结果暂未确认，请先查询状态；后续步骤及工程任务未执行。"
		}
		if result.Pending && err == nil {
			return errDialogueDeferred
		}
		if result.Text == "" {
			result.Rejected = true
			result.Text = "管理操作未返回可核对的结果，后续步骤及工程任务未执行。"
		}
		texts = append(texts, result.Text)
		if !result.Rejected && (bindingCommand(command.Command) || call.Name == "inherit" || call.Name == "recover" && strings.TrimSpace(call.Argument) == "new") {
			if route := f.route(in.Request.Origin); route != nil {
				applyWorkspaceRoute(&in, *route)
			}
			frozen, _ := json.Marshal(in)
			if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue_inputs SET data=? WHERE id=?", string(frozen), id); e != nil {
				return e
			}
		}
		if result.Rejected {
			state = "rejected"
		} else {
			state = "planned"
		}
		b, _ := json.Marshal(texts)
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_dialogue SET state=?,step=?,receipts=? WHERE id=?", state, step+1, string(b), id); e != nil {
			return e
		}
		if result.Rejected {
			return f.finishAs(ctx, id, in, strings.Join(texts, "\n\n"), sourceWarning)
		}
	}
	if state == "rejected" {
		return f.finishAs(ctx, id, in, strings.Join(texts, "\n\n"), sourceWarning)
	}
	if plan.Clarification != "" {
		var replies []replyMessage
		if len(texts) > 0 {
			replies = append(replies, replyMessage{Text: strings.Join(texts, "\n\n"), Source: sourceSystem})
		}
		replies = append(replies, replyMessage{Text: plan.Clarification, Source: sourceManagement})
		return f.finishReplies(ctx, id, in, replies)
	}
	if plan.Dispatch {
		if !f.dialogueScopeCurrent(in) {
			return f.reject(ctx, id, in, "规划期间执行目标或工作目录已变化，本条工程请求未入队。可用 / 开头继续说明正确目标。")
		}
		// Original request, attachments/history and stable admission ID are kept.
		// SubmitOnce checks the actual bound path again before acquiring resources.
		in.Planned = true
		tx, e := f.db.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		defer tx.Rollback()
		if len(texts) > 0 {
			request, _ := json.Marshal(in.Request)
			if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_receipts(id,message,thread,text,request,source) VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING", p.Key(id, "management"), in.Message, in.Request.Origin.Thread != "", strings.Join(texts, "\n\n"), string(request), sourceSystem); e != nil {
				return e
			}
		}
		encoded, _ := json.Marshal(in)
		updated, err := tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET kind='submit',data=? WHERE id=? AND done=0", string(encoded), id)
		if err != nil {
			return err
		}
		if n, err := updated.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return nil
		}
		return tx.Commit()
	}
	return f.finish(ctx, id, in, strings.Join(texts, "\n\n"))
}
