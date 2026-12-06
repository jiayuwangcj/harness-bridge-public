package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type GroupPanelSender func(context.Context, Inbound, string, string, string) (string, error)
type GroupPanelLookup func(context.Context, p.Origin, string) error
type sdkCreateMessage func(context.Context, *im.CreateMessageReq, ...larkcore.RequestOptionFunc) (*im.CreateMessageResp, error)

func groupPanelSender(send sdkReply, patch sdkPatch, create ...sdkCreateMessage) GroupPanelSender {
	return func(ctx context.Context, in Inbound, message, uuid, body string) (string, error) {
		ctx = context.WithValue(ctx, peerSendKey{}, new(atomic.Int32))
		if message != "" {
			r, err := patch(ctx, im.NewPatchMessageReqBuilder().MessageId(message).Body(im.NewPatchMessageReqBodyBuilder().Content(body).Build()).Build())
			if err != nil || r == nil || !r.Success() {
				return "", p.ErrUnavailable
			}
			return message, nil
		}
		if in.Message == "" {
			if in.Request.Origin.Kind != "group" || in.Request.Origin.Chat == "" {
				return "", p.ErrForbidden
			}
			if len(create) == 0 || create[0] == nil {
				return "", p.ErrUnsupported
			}
			body := im.NewCreateMessageReqBodyBuilder().ReceiveId(in.Request.Origin.Chat).MsgType("interactive").Content(body).Uuid(uuid).Build()
			r, err := create[0](ctx, im.NewCreateMessageReqBuilder().ReceiveIdType("chat_id").Body(body).Build())
			if err != nil || r == nil || !r.Success() || r.Data == nil || value(r.Data.MessageId) == "" {
				return "", p.ErrUnavailable
			}
			return *r.Data.MessageId, nil
		}
		r, err := send(ctx, im.NewReplyMessageReqBuilder().MessageId(in.Message).Body(im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(body).Uuid(uuid).ReplyInThread(false).Build()).Build())
		if err != nil || r == nil || !r.Success() || r.Data == nil || value(r.Data.MessageId) == "" {
			return "", p.ErrUnavailable
		}
		return *r.Data.MessageId, nil
	}
}

func (f *Frontend) openGroupPanels(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_group_panels(scope TEXT PRIMARY KEY,data TEXT NOT NULL,message TEXT NOT NULL DEFAULT '',state TEXT NOT NULL DEFAULT 'new',body TEXT NOT NULL DEFAULT '',updated BIGINT NOT NULL DEFAULT 0);
UPDATE hb_feishu_group_panels SET state='unknown' WHERE state='creating';`)
	return err
}

func (f *Frontend) queueGroupPanel(ctx context.Context, tx *sql.Tx, in Inbound) error {
	if _, ok := f.projectGroup(in.Request.Origin); !ok {
		return nil
	}
	root := groupRoot(in.Request.Origin)
	if root != in.Request.Origin {
		return nil
	}
	raw, _ := json.Marshal(in)
	_, err := tx.ExecContext(ctx, "INSERT INTO hb_feishu_group_panels(scope,data) VALUES(?,?) ON CONFLICT DO NOTHING", p.Fingerprint(root), string(raw))
	return err
}

type panelTask struct {
	id      string
	text    string
	label   string
	rank    int
	updated int64
	usage   json.RawMessage
}

func panelTaskLabel(t p.Task) (string, int) {
	phase := string(t.State)
	if t.Result != nil && t.Result.Phase != "" && !t.State.Terminal() {
		phase = t.Result.Phase
	}
	switch phase {
	case "queued":
		return "排队中", 1
	case "dispatching", "accepted", "running":
		return "运行中", 2
	case "paused":
		return "额度暂停", 3
	case "unknown":
		return "执行状态待核对", 4
	case "succeeded":
		return "执行完成", 0
	case "failed":
		return "执行失败", 0
	case "cancelled":
		return "已停止", 0
	default:
		if phase == "" {
			phase = "未知"
		}
		return phase, 0
	}
}

func parsePanelTask(raw string, updated int64) (panelTask, p.Task, error) {
	var task p.Task
	if json.Unmarshal([]byte(raw), &task) != nil {
		return panelTask{}, task, p.ErrUnavailable
	}
	var input struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(task.Request.Input, &input)
	label, rank := panelTaskLabel(task)
	entry := panelTask{id: task.ID, text: input.Text, label: label, rank: rank, updated: updated}
	if task.Result != nil {
		entry.usage = task.Result.Usage
	}
	return entry, task, nil
}

func (f *Frontend) groupPanelTasks(ctx context.Context, origin p.Origin) ([]panelTask, []panelTask, error) {
	root := groupRoot(origin)
	read := func(query string, limit int) ([]panelTask, error) {
		rows, err := f.db.QueryContext(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []panelTask
		for rows.Next() {
			var raw string
			var updated int64
			if rows.Scan(&raw, &updated) != nil {
				return nil, p.ErrUnavailable
			}
			entry, task, err := parsePanelTask(raw, updated)
			if err != nil {
				return nil, err
			}
			if groupRoot(task.Request.Origin) != root {
				continue
			}
			out = append(out, entry)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return out, nil
	}
	active, err := read("SELECT data,updated FROM hb_feishu_task_views WHERE done=0 ORDER BY updated DESC", 0)
	if err != nil {
		return nil, nil, err
	}
	completed, err := read("SELECT data,updated FROM hb_feishu_task_views WHERE done=1 ORDER BY updated DESC LIMIT 200", 10)
	if err != nil {
		return nil, nil, err
	}
	return active, completed, nil
}

func panelTaskLine(t panelTask) string {
	text := strings.Join(strings.Fields(t.text), " ")
	text = strings.NewReplacer("`", "'", "*", "", "[", "(", "]", ")", "_", " ").Replace(text)
	if text == "" {
		text = "（无文本）"
	}
	if r := []rune(text); len(r) > 28 {
		text = string(r[:28]) + "…"
	}
	id := t.id
	if len(id) > 8 {
		id = id[:8]
	}
	return "• `" + id + "` " + text + " — " + t.label + " · " + time.UnixMilli(t.updated).Format("15:04")
}

func panelUsage(tasks []panelTask) string {
	for _, task := range tasks {
		if len(task.usage) == 0 || string(task.usage) == "null" {
			continue
		}
		id := task.id
		if len(id) > 8 {
			id = id[:8]
		}
		return "最近完成任务 `" + id + "`\n" + tokenFooter(task.usage) + "\n账户余额：群内发送 /usage 查询"
	}
	return "暂无已完成任务的 Token 统计\n账户余额：群内发送 /usage 查询"
}

func panelField(label, value string, short bool) any {
	return map[string]any{"is_short": short, "text": map[string]string{"tag": "lark_md", "content": "**" + label + "**\n" + value}}
}

func panelPath(value string) string {
	return "`" + strings.ReplaceAll(value, "`", "'") + "`"
}

func (f *Frontend) projectPanelBody(ctx context.Context, in Inbound) (string, error) {
	route := f.route(in.Request.Origin)
	if route == nil || route.Binding == nil {
		return "", p.ErrForbidden
	}
	phase := "空闲"
	source := sourceSystem
	active, completed, err := f.groupPanelTasks(ctx, in.Request.Origin)
	if err != nil {
		return "", err
	}
	priority := 0
	for _, task := range active {
		if task.rank > priority {
			phase, priority = task.label, task.rank
		}
	}
	if priority >= 3 {
		source = sourceWarning
	}
	if manager, ok := f.client.(port.AgentManager); ok {
		readCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		op := p.AgentOperation{Version: p.AgentVersion, ID: p.Key("group-panel-status", p.Fingerprint(in.Request.Origin)), Origin: in.Request.Origin, Target: route.Target, Workspace: route.Workspace, WorkspacePath: route.Binding.Path, Session: route.Session, Action: "status", Arguments: json.RawMessage(`{}`)}
		result, readErr := manager.Manage(readCtx, op, "")
		cancel()
		var status struct {
			Phase string `json:"phase"`
		}
		if readErr != nil || result.Version != p.AgentVersion || len(result.Data) > p.MaxPayload || json.Unmarshal(result.Data, &status) != nil || status.Phase == "" {
			phase, source = "节点状态暂不可用", sourceWarning
		} else if priority == 0 {
			switch status.Phase {
			case "requires_reconciliation", "unknown":
				phase, source = "执行状态待核对", sourceWarning
			case "running":
				phase = "运行中"
			}
		}
	}
	access := f.groupAccess(ctx, in.Request.Origin)
	role := map[string]string{"administrator": "管理员", "owner": "群主", "member": "成员"}[access.BotRole]
	if role == "" {
		role = "待核对"
	}
	if access.BotRole == "member" {
		source = sourceWarning
		role += "（未获管理员身份）"
	}
	read := "已接收的普通群消息直接处理，无需 @"
	if access.ReadAllKnown && !access.ReadAll {
		read = "缺少群消息权限，飞书尚未推送普通消息"
		source = sourceWarning
	}
	if !access.ReadAllKnown {
		read = "群消息权限待核对"
	}
	recent := append(append([]panelTask{}, active...), completed...)
	sort.SliceStable(recent, func(i, j int) bool { return recent[i].updated > recent[j].updated })
	if len(recent) > 3 {
		recent = recent[:3]
	}
	lines := make([]string, 0, len(recent))
	for _, task := range recent {
		lines = append(lines, panelTaskLine(task))
	}
	tasksText := "暂无任务记录"
	if len(lines) > 0 {
		tasksText = strings.Join(lines, "\n")
	}
	elements := []any{
		map[string]any{"tag": "div", "fields": []any{
			panelField("工程目录", panelPath(route.Binding.Path), false),
			panelField("执行节点", route.Target.Node, true),
			panelField("机器人身份", role, true),
			panelField("消息接收", read, true),
			panelField("工作区", route.Binding.Workspace, true),
		}},
		map[string]any{"tag": "hr"},
		map[string]any{"tag": "div", "text": map[string]string{"tag": "lark_md", "content": "**近期任务**\n" + tasksText}},
		map[string]any{"tag": "div", "text": map[string]string{"tag": "lark_md", "content": "**用量**\n" + panelUsage(completed)}},
		map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": "自动复核 · 更新 " + time.Now().Format("01-02 15:04") + " · 话题使用独立会话"}},
	}
	card := map[string]any{"elements": elements}
	if access.ReadAllKnown && !access.ReadAll {
		auth := "https://open.feishu.cn/app/" + in.Request.Origin.App + "/auth?q=im:message.group_msg&op_from=openapi&token_type=tenant"
		card["elements"] = append(card["elements"].([]any), compactActions([]any{map[string]any{"tag": "button", "text": map[string]string{"tag": "plain_text", "content": "开启群消息权限并发布"}, "type": "primary", "url": auth}}))
	}
	card["config"] = map[string]bool{"update_multi": true}
	applyPanel(card, source, "● "+route.Binding.Workspace+" · "+phase)
	raw, _ := json.Marshal(card)
	return string(raw), nil
}

// One stable message per group, patched only when its observed state changes.
// An uncertain initial send is never replaced by a new UUID/message.
func (f *Frontend) GroupPanelsOnce(ctx context.Context) error {
	if !f.config.ProjectGroups || f.groupPanel == nil {
		return nil
	}
	var scope, raw, message, state, body string
	err := f.db.QueryRowContext(ctx, "SELECT scope,data,message,state,body FROM hb_feishu_group_panels WHERE state IN ('new','known') AND updated<? ORDER BY updated LIMIT 1", time.Now().Add(-5*time.Second).UnixMilli()).Scan(&scope, &raw, &message, &state, &body)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if _, busy := f.groupPanelActive.LoadOrStore(scope, true); busy {
		return nil
	}
	defer f.groupPanelActive.Delete(scope)
	var in Inbound
	if json.Unmarshal([]byte(raw), &in) != nil || p.Fingerprint(in.Request.Origin) != scope || in.Request.Origin.Thread != "" {
		return p.ErrInvalid
	}
	if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_panels SET updated=? WHERE scope=?", time.Now().UnixMilli(), scope); err != nil {
		return err
	}
	if _, ok := f.projectGroup(in.Request.Origin); !ok {
		return nil
	}
	next, err := f.projectPanelBody(ctx, in)
	if err != nil {
		return err
	}
	if next == body && message != "" {
		return nil
	}
	if message == "" {
		if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_panels SET state='creating',body=? WHERE scope=?", next, scope); err != nil {
			return err
		}
	}
	ref, sendErr := f.groupPanel(ctx, in, message, p.Key("project-panel", scope)[:32], next)
	if sendErr != nil || ref == "" {
		if message == "" {
			_, _ = f.db.ExecContext(context.WithoutCancel(ctx), "UPDATE hb_feishu_group_panels SET state='unknown' WHERE scope=?", scope)
		}
		return p.ErrUnavailable
	}
	_, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_panels SET state='known',message=?,body=? WHERE scope=?", ref, next, scope)
	return err
}

// An owner can associate the already visible card after a lost create response.
// The platform lookup proves this bot and this group before a local association;
// no second message is sent and no model work is replayed.
func (f *Frontend) associateGroupPanel(ctx context.Context, id string, in Inbound, reference string) error {
	if reference == "" || len(reference) > 128 || strings.ContainsAny(reference, " /?#\t\r\n") || f.groupPanelLookup == nil {
		return f.reject(ctx, id, in, "用法：/group panel 原状态卡消息ID；需先确认是本机器人在本群发送的卡片。")
	}
	scope := p.Fingerprint(groupRoot(in.Request.Origin))
	if _, busy := f.groupPanelActive.LoadOrStore(scope, true); busy {
		return f.reject(ctx, id, in, "状态卡正在更新，请稍后查询。")
	}
	defer f.groupPanelActive.Delete(scope)
	var state, message string
	err := f.db.QueryRowContext(ctx, "SELECT state,message FROM hb_feishu_group_panels WHERE scope=?", scope).Scan(&state, &message)
	if err == sql.ErrNoRows {
		return f.reject(ctx, id, in, "本群尚未建立工程状态卡，请先在群主聊天绑定工程目录。")
	}
	if err != nil {
		return err
	}
	if state == "known" {
		if message != reference {
			return f.reject(ctx, id, in, "本群已有确认的工程状态卡，未替换其他消息。")
		}
		return f.finish(ctx, id, in, "工程状态卡已关联，无需重复操作。")
	}
	if state != "unknown" && state != "creating" {
		return f.reject(ctx, id, in, "状态卡尚未发生未知投递，未更改消息关联。")
	}
	if err := f.groupPanelLookup(ctx, groupRoot(in.Request.Origin), reference); err != nil {
		return f.reject(ctx, id, in, "未能确认这条消息属于本机器人和当前群，没有关联或修改。")
	}
	if _, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_group_panels SET state='known',message=?,body='',updated=0 WHERE scope=? AND state IN ('unknown','creating')", reference, scope); err != nil {
		return err
	}
	return f.finish(ctx, id, in, "已核验并关联指定的本机器人群卡片，后续在同一张卡片更新工程状态。没有新发卡片或重跑任务。")
}
