package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

var agentCommands = map[string]bool{"/node": true, "/group": true, "/artifacts": true, "/plugins": true, "/handoff": true, "/cluster": true, "/append": true, "/recover": true, "/inherit": true, "/workspace": true, "/path": true, "/target": true, "/help": true, "/model": true, "/models": true, "/status": true, "/usage": true, "/ps": true, "/stop": true, "/cancel": true, "/steer": true, "/resume": true, "/compact": true, "/side": true, "/workspaces": true, "/sessions": true, "/bind": true, "/topic": true, "/reset": true}

// Chat aliases resolve to the existing operation so saved plans, mutation IDs,
// route barriers and native session mappings keep their original semantics.
var agentCommandAliases = map[string]string{"/agent": "/target", "/harness": "/target"}

func canonicalAgentCommand(command string) string {
	if canonical, ok := agentCommandAliases[command]; ok {
		return canonical
	}
	return command
}

const agentHelp = `可用命令：
普通消息直接交给当前工程 agent；/ 后写自然语言才调用管理模型，例如：/ 切换到 cc。
以下已有命令直接处理，不调用管理模型：
/append adjust|cancel|recover 立即调整、取消排队消息或核对未知调整（多条消息需指定编号）
/recover [reconcile 任务ID|delivery 任务ID|receipts|new] 独立查询、核对、投递恢复或新建会话
/model [模型 [推理强度]] 查看或修改下一轮模型
/plugins [list|search 关键词|install npm包 精确版本|enable 包|disable 包|status 操作ID|recover 操作ID] 原生插件管理
/models 原生模型目录与推理强度
/status [任务ID] 当前会话或指定任务状态
/usage 账户余额（上游支持时）、原生限额与最近任务用量
/group [status|name 群名|description 群描述|announcement 工程公告|recover 操作ID] 本群工程信息
/node [节点名或Agent代号] 在机器人私聊选择今后新工程群的默认节点
/cluster 整个集群状态（仅管理员入口开放）
/ps 本人当前会话任务
/stop [任务ID] 停止活动或最早排队任务
/cancel [任务ID] 取消排队或额度暂停任务
/steer [任务ID] 新方向 向当前活动补充输入
/resume [任务ID] 显式继续额度暂停活动
/workspaces 查看当前目标已授权的实际工作路径
/workspace [代号或绝对路径] 查看或切换工作路径（/path 同义）
/sessions 查看当前目录的历史会话选择卡片
/inherit 序号或new 卡片回调不可用时的兼容选择入口
/bind 会话ID 同工作区、授权及空闲校验后绑定
/reset 解除当前会话映射，保留原生历史
/topic 工作区代号 创建群话题或确认已有话题绑定
/side 独立话题使用说明
/compact 压缩当前原生上下文（节点支持时），保留历史；按任务排队，可查询和停止
/history [条数] 任务 显式读取当前窗口历史
/handoff [recover|cancel] 查询、恢复或撤销当前窗口的历史交接
/agent [cc|cx|cu|agy|完整代号] 查看或切换当前工程的 Agent（cc=Claude Code，cx=Codex，cu=Cursor Agent，agy=Google Antigravity）；不迁移工程；/harness、/target 兼容
/help 此帮助
权限与能力以当前节点的实际配置为准。`

func (f *Frontend) agentOperation(ctx context.Context, id string, in Inbound, action string, args any) (json.RawMessage, error) {
	manager, ok := f.client.(port.AgentManager)
	if !ok {
		return nil, p.ErrUnsupported
	}
	raw, _ := json.Marshal(args)
	op := p.AgentOperation{Version: p.AgentVersion, ID: p.Key("feishu-agent", id), Origin: in.Request.Origin, Target: in.Request.Target, Workspace: in.Request.Workspace, WorkspacePath: in.Request.WorkspacePath, Session: in.Request.Session, Action: action, Arguments: raw}
	result, e := manager.Manage(ctx, op, "")
	if e != nil {
		return nil, e
	}
	if result.Version != p.AgentVersion || !json.Valid(result.Data) {
		return nil, p.ErrUnavailable
	}
	return result.Data, nil
}
func (f *Frontend) agentError(ctx context.Context, id string, in Inbound, e error) error {
	text := "操作结果待核对。"
	for _, v := range []struct {
		err  error
		text string
	}{{p.ErrUnsupported, "当前 Agent 不支持此操作。"}, {p.ErrInvalid, "设置无效，未更改。"}, {p.ErrForbidden, "此操作未获授权。"}, {p.ErrConflict, "有任务尚未结束或待核对。"}, {p.ErrNotFound, "未找到目标。"}} {
		if errors.Is(e, v.err) {
			text = v.text
			break
		}
	}
	if r, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
		r.Rejected = true
	}
	return f.finishChoicesAs(ctx, id, in, text, sourceWarning, noticeAction{Label: "查看状态", Command: "/status"}, noticeAction{Label: "故障恢复", Command: "/recover"})
}
func (f *Frontend) agentControl(ctx context.Context, id string, in Inbound) (bool, error) {
	in.Command = canonicalAgentCommand(in.Command)
	if !agentCommands[in.Command] {
		return false, nil
	}
	fields := strings.Fields(in.Text)
	args := fields[1:]
	if _, ok := f.client.(port.AgentManager); !ok && in.Task != "" && (in.Command == "/stop" || in.Command == "/steer") {
		return false, nil
	}
	if f.config.SessionPicker && in.Command == "/sessions" {
		return true, f.showSessionPicker(ctx, id, in)
	}
	if in.Command == "/inherit" && (f.config.SessionPicker || strings.TrimSpace(strings.TrimPrefix(in.Text, in.Command)) == "new") {
		return true, f.chooseSessionText(ctx, id, in, strings.TrimSpace(strings.TrimPrefix(in.Text, in.Command)))
	}
	if in.Command == "/append" {
		return true, f.supplementCommand(ctx, id, in, args)
	}
	if in.Command == "/recover" {
		return true, f.recoverControl(ctx, id, in, args)
	}
	if in.Command == "/cluster" {
		return true, f.inspectCluster(ctx, id, in, args)
	}
	if in.Command == "/plugins" {
		return true, f.pluginsControl(ctx, id, in, args)
	}
	if in.Command == "/artifacts" {
		return true, f.artifactsControl(ctx, id, in, args)
	}
	if in.Command == "/group" {
		return true, f.groupControl(ctx, id, in)
	}
	if in.Command == "/node" {
		return true, f.selectProjectNode(ctx, id, in, args)
	}
	if in.Command == "/handoff" {
		return true, f.handoffControl(ctx, id, in, args)
	}
	if in.Command == "/target" {
		return true, f.selectTarget(ctx, id, in, args)
	}
	if in.Command == "/help" {
		if len(args) > 0 && args[0] == "commands" {
			return true, f.finish(ctx, id, in, agentHelp)
		}
		return true, f.finishChoices(ctx, id, in, "普通消息交给当前 Agent；以 / 开头可管理工程。", noticeAction{Label: "当前状态", Command: "/status"}, noticeAction{Label: "选择 Agent", Command: "/target"}, noticeAction{Label: "选择模型", Command: "/models"}, noticeAction{Label: "工作目录", Command: "/workspaces"}, noticeAction{Label: "历史会话", Command: "/sessions"}, noticeAction{Label: "余额与限额", Command: "/usage"}, noticeAction{Label: "故障恢复", Command: "/recover"}, noticeAction{Label: "高级命令", Command: "/help commands"})
	}
	if in.Command == "/compact" {
		return true, f.compactControl(ctx, id, in)
	}
	if in.Command == "/model" {
		return true, f.modelControl(ctx, id, in, args)
	}
	if in.Command == "/models" {
		return true, f.modelsControl(ctx, id, in, args)
	}
	if in.Command == "/workspaces" {
		return true, f.showWorkspaces(ctx, id, in)
	}
	if in.Command == "/workspace" || in.Command == "/path" {
		return true, f.selectWorkspace(ctx, id, in, strings.TrimSpace(strings.TrimPrefix(in.Text, in.Command)))
	}
	if in.Command == "/topic" {
		if len(args) != 1 || args[0] != in.Request.Workspace {
			return true, f.finish(ctx, id, in, "请使用当前窗口已授权的工作区代号；不能指定主机路径。")
		}
		if in.Request.Origin.Thread != "" {
			return true, f.finish(ctx, id, in, "当前话题已绑定工作区："+in.Request.Workspace)
		}
		return true, f.createTopic(ctx, id, in)
	}
	if in.Command == "/status" && len(args) == 0 {
		if route := f.route(in.Request.Origin); route == nil || route.Binding == nil {
			return true, f.unboundNotice(ctx, id, in)
		}
	}
	if in.Command == "/status" && len(args) > 0 {
		return false, nil
	}
	if in.Command == "/stop" || in.Command == "/cancel" || in.Command == "/resume" || in.Command == "/steer" {
		var tasks []p.Task
		lookup := ""
		if in.Command != "/steer" && len(args) > 0 {
			lookup = args[0]
		}
		if lookup == "" {
			if target, ok := in.ControlTargets[strings.TrimPrefix(in.Command, "/")]; ok && target.Known {
				lookup = target.ID
			}
		}
		if lookup != "" {
			task, e := f.client.Get(ctx, lookup)
			if errors.Is(e, p.ErrNotFound) || errors.Is(e, p.ErrForbidden) {
				return true, f.reject(ctx, id, in, "指定任务不存在或不属于当前会话。")
			}
			if e != nil {
				return true, f.agentError(ctx, id, in, e)
			}
			if task.ID != lookup || sessionScope(task.Request) != sessionScope(in.Request) {
				return true, f.reject(ctx, id, in, "指定任务不属于当前会话。")
			}
			tasks = []p.Task{task}
		} else {
			raw, e := f.agentOperation(ctx, id, in, "ps", map[string]any{})
			if e != nil {
				return true, f.agentError(ctx, id, in, e)
			}
			if json.Unmarshal(raw, &tasks) != nil {
				return true, p.ErrUnavailable
			}
		}
		var scoped []p.Task
		for _, task := range tasks {
			if sessionScope(task.Request) == sessionScope(in.Request) {
				scoped = append(scoped, task)
			}
		}
		tasks = scoped
		var chosen *p.Task
		// First honor an explicit ID from the same complete origin/session.
		if len(args) > 0 {
			for i := range tasks {
				if tasks[i].ID == args[0] {
					chosen = &tasks[i]
					args = args[1:]
					break
				}
			}
		}
		if chosen == nil {
			if in.Command == "/steer" && len(args) > 0 { // args are the new direction.
			} else if len(args) > 0 {
				return true, f.reject(ctx, id, in, "指定任务不属于当前会话。")
			}
			kind := strings.TrimPrefix(in.Command, "/")
			if target, pinned := in.ControlTargets[kind]; pinned {
				if !target.Known {
					return true, f.reject(ctx, id, in, "规划时未能确认活动目标，本次没有控制任何任务。可以直接再次查询或说明需求。")
				}
				if target.ID != "" {
					for i := range tasks {
						if tasks[i].ID == target.ID && tasks[i].Attempt == target.Attempt {
							chosen = &tasks[i]
							break
						}
					}
					if chosen == nil {
						return true, f.reject(ctx, id, in, "原控制目标已变化，未转而操作后来的任务。可用 / 开头说明新的目标。")
					}
				}
			} else {
				chosen = taskForControl(tasks, kind)
			}
		}
		if chosen == nil {
			if len(args) == 0 && (in.Command == "/stop" || in.Command == "/cancel") {
				if count, e := f.cancelHeldSubmissions(ctx, in); e != nil {
					return true, e
				} else if count > 0 {
					return true, f.finish(ctx, id, in, fmt.Sprintf("已取消 %d 条等待会话选择、尚未入队的工程请求。", count))
				}
			}
			return true, f.reject(ctx, id, in, "当前会话没有符合条件的任务。")
		}
		if chosen.State.Terminal() {
			return true, f.reject(ctx, id, in, "任务已结束："+string(chosen.State))
		}
		kind := "cancel"
		var payload json.RawMessage
		if in.Command == "/resume" {
			kind = "resume"
			if chosen.Result == nil || chosen.Result.Phase != "paused" {
				return true, f.reject(ctx, id, in, "仅可继续已确认的额度暂停活动。")
			}
		}
		if in.Command == "/cancel" && chosen.State != p.Queued && (chosen.Result == nil || chosen.Result.Phase != "paused") {
			return true, f.reject(ctx, id, in, "运行中的任务请使用 /stop。")
		}
		if in.Command == "/steer" {
			kind = "steer"
			if len(args) == 0 {
				return true, f.reject(ctx, id, in, "请提供新方向。")
			}
			text := in.Supplement
			if text == "" {
				text = strings.TrimSpace(strings.TrimPrefix(in.Text, "/steer"))
				if strings.HasPrefix(text, chosen.ID) {
					text = strings.TrimSpace(strings.TrimPrefix(text, chosen.ID))
				}
			}
			return true, f.stageSupplement(ctx, id, in, *chosen, text, false)
		}
		receipt, e := f.client.Control(ctx, chosen.ID, p.Control{ID: p.Key("feishu-control", id), Kind: kind, Payload: payload})
		if e != nil {
			return true, f.agentError(ctx, id, in, e)
		}
		return true, f.finish(ctx, id, in, "控制请求："+receipt.Status+"。已受理不等于已经停止或完成。")
	}
	action := strings.TrimPrefix(in.Command, "/")
	params := map[string]any{}
	switch action {
	case "sessions":
		if len(args) > 0 {
			if page, e := strconv.Atoi(args[0]); e == nil {
				if page < 1 || page > 100000 {
					return true, f.reject(ctx, id, in, "页码无效。")
				}
				params["page"] = page
			} else {
				params["search"] = strings.Join(args, " ")
			}
		}
	case "bind":
		if len(args) != 1 {
			return true, f.reject(ctx, id, in, "用法：/bind 会话ID；仅允许本桥接器已授权的同工作区会话。")
		}
		params["session"] = args[0]
	}
	if action == "reset" || action == "bind" {
		if err := f.clearHandoffBinding(ctx, in); err != nil {
			return true, err
		}
	}
	raw, e := f.agentOperation(ctx, id, in, action, params)
	if e != nil {
		return true, f.agentError(ctx, id, in, e)
	}
	text, e := renderAgentResponse(action, raw)
	if e != nil {
		return true, e
	}
	if action == "status" {
		return true, f.finishChoices(ctx, id, in, text, noticeAction{Label: "选择 Agent", Command: "/target"}, noticeAction{Label: "选择模型", Command: "/models"}, noticeAction{Label: "工作目录", Command: "/workspaces"}, noticeAction{Label: "历史会话", Command: "/sessions"}, noticeAction{Label: "故障恢复", Command: "/recover"})
	}
	if action == "usage" {
		return true, f.finishChoices(ctx, id, in, text, noticeAction{Label: "刷新限额", Command: "/usage"})
	}
	if action == "ps" {
		var tasks []p.Task
		_ = json.Unmarshal(raw, &tasks)
		var actions []noticeAction
		for _, task := range tasks {
			if sessionScope(task.Request) == sessionScope(in.Request) && !task.State.Terminal() {
				actions = append(actions, noticeAction{Label: "查看任务", Command: "/status " + task.ID, Task: task.ID, Attempt: task.Attempt})
				if task.State == p.Unknown {
					actions = append(actions, noticeAction{Label: "核对状态", Command: "/recover reconcile " + task.ID, Task: task.ID, Attempt: task.Attempt})
				} else {
					actions = append(actions, noticeAction{Label: "停止任务", Command: "/stop " + task.ID, Task: task.ID, Attempt: task.Attempt})
				}
			}
			if len(actions) >= 24 {
				break
			}
		}
		return true, f.finishChoices(ctx, id, in, text, actions...)
	}
	return true, f.finish(ctx, id, in, text)
}
func compactStrings(a []string) []string {
	var out []string
	for _, v := range a {
		if len(out) == 0 || out[len(out)-1] != v {
			out = append(out, v)
		}
	}
	return out
}
func renderAgentResponse(action string, raw json.RawMessage) (string, error) {
	if action == "ps" {
		var tasks []p.Task
		if json.Unmarshal(raw, &tasks) != nil {
			return "", p.ErrUnavailable
		}
		var lines []string
		for _, t := range tasks {
			if !t.State.Terminal() {
				phase := string(t.State)
				if t.Result != nil && t.Result.Phase != "" {
					phase = t.Result.Phase
				}
				lines = append(lines, t.ID+" · "+phase)
			}
		}
		if len(lines) == 0 {
			return "当前会话没有待处理任务。", nil
		}
		return strings.Join(lines, "\n"), nil
	}
	var value map[string]json.RawMessage
	if json.Unmarshal(raw, &value) != nil {
		return "", p.ErrUnavailable
	}
	if action == "models" {
		var list []struct {
			Model   string `json:"model"`
			Efforts []struct {
				Effort string `json:"reasoningEffort"`
			} `json:"supportedReasoningEfforts"`
		}
		if json.Unmarshal(value["models"], &list) != nil {
			return "", p.ErrUnavailable
		}
		lines := []string{"原生模型目录（目录不代表当前账户一定有使用额度）："}
		for _, m := range list {
			var efforts []string
			for _, e := range m.Efforts {
				efforts = append(efforts, e.Effort)
			}
			lines = append(lines, m.Model+" · "+strings.Join(efforts, ", "))
		}
		return strings.Join(lines, "\n"), nil
	}
	if action == "sessions" {
		var list []struct {
			ID     string           `json:"id"`
			Thread string           `json:"thread"`
			Model  p.ModelSelection `json:"model"`
		}
		_ = json.Unmarshal(value["sessions"], &list)
		lines := []string{"本桥接器已授权的同工作区会话："}
		for _, s := range list {
			lines = append(lines, s.Thread+" · "+s.Model.Model)
		}
		if len(list) == 0 {
			lines = append(lines, "暂无")
		}
		return strings.Join(lines, "\n"), nil
	}
	if action == "status" || action == "model" {
		var status agentModelStatus
		_ = json.Unmarshal(raw, &status)
		text := "下一轮模型：" + status.selection().Model + " · 思考强度：" + status.effortLabel()
		if action == "model" {
			return text, nil
		}
		for _, entry := range []struct{ key, label string }{{"path", "工作路径"}, {"session_title", "会话名称"}, {"running_model", "最近/运行模型配置"}, {"phase", "活动状态"}} {
			var v string
			_ = json.Unmarshal(value[entry.key], &v)
			if entry.key == "phase" && v == "quota_exhausted" {
				v = "额度不足"
			}
			if v != "" {
				text += "\n" + entry.label + "：" + v
			}
		}
		if quota := quotaStatusText(value["quota"], time.Now()); quota != "" {
			text += "\n额度状态：" + quota
		}
		return text, nil
	}
	if action == "usage" {
		return renderUsage(value), nil
	}
	if action == "bind" {
		return "会话绑定已保存，保留目标会话的模型设置。", nil
	}
	if action == "reset" {
		return "当前窗口已解除上下文映射；工作区和原生历史保留，下条任务使用新会话。", nil
	}
	var message string
	if json.Unmarshal(value["message"], &message) == nil {
		return message, nil
	}
	return fmt.Sprintf("操作已返回：%s", action), nil
}

func renderUsage(value map[string]json.RawMessage) string {
	balance := balanceText(value["balance"], true, time.Now())
	quota := quotaStatusText(value["quota"], time.Now())
	text := "原生账户限额（不是账单余额）："
	var available bool
	_ = json.Unmarshal(value["rate_limits_available"], &available)
	if !available {
		if balance != "" {
			if quota != "" {
				balance += "\n" + quota
			}
			if raw := value["usage"]; len(raw) > 0 && string(raw) != "null" {
				balance += "\n" + tokenFooter(raw)
			}
			return balance
		}
		text += "\n上游暂未提供，未推算额度。"
		if quota != "" {
			text += "\n" + quota
		}
		if raw := value["usage"]; len(raw) > 0 && string(raw) != "null" {
			text += "\n" + tokenFooter(raw)
		}
		return text
	}
	if balance != "" {
		text = balance + "\n" + text
	}
	var native struct {
		Limits struct {
			Primary *struct {
				Used    float64 `json:"usedPercent"`
				Reset   *int64  `json:"resetsAt"`
				Minutes *int    `json:"windowDurationMins"`
			} `json:"primary"`
			Secondary *struct {
				Used    float64 `json:"usedPercent"`
				Reset   *int64  `json:"resetsAt"`
				Minutes *int    `json:"windowDurationMins"`
			} `json:"secondary"`
		} `json:"rateLimits"`
	}
	_ = json.Unmarshal(value["native"], &native)

	add := func(label string, used float64, reset *int64, minutes *int) {
		text += fmt.Sprintf("\n%s已用 %.1f%%", label, used)
		if minutes != nil {
			text += fmt.Sprintf("（%d 分钟窗口）", *minutes)
		}
		if reset != nil {
			text += "，重置 " + time.Unix(*reset, 0).Format(time.RFC3339)
		}
	}
	if v := native.Limits.Primary; v != nil {
		add("主窗口", v.Used, v.Reset, v.Minutes)
	}
	if v := native.Limits.Secondary; v != nil {
		add("次窗口", v.Used, v.Reset, v.Minutes)
	}
	if native.Limits.Primary == nil && native.Limits.Secondary == nil {
		text += "\n上游未返回可显示的限额窗口。"
	}
	if quota != "" {
		text += "\n" + quota
	}
	if raw := value["usage"]; len(raw) > 0 && string(raw) != "null" {
		text += "\n" + tokenFooter(raw)
	}
	return text
}
