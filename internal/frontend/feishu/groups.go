package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type groupOperation = groupops.Record

func (f *Frontend) openGroupOperations(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_group_operations(id TEXT PRIMARY KEY,scope TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL);
UPDATE hb_feishu_group_operations SET state='unknown' WHERE state='writing';`)
	return err
}

func (f *Frontend) GroupsOnce(ctx context.Context) error {
	id, in, _, err := f.pending(ctx, "group_control")
	if err != nil || id == "" {
		return err
	}
	if !f.authorized(in.Request) {
		return f.discard(ctx, id)
	}
	if _, busy := f.groupActive.LoadOrStore("input:"+id, true); busy {
		return nil
	}
	defer f.groupActive.Delete("input:" + id)
	return f.groupControl(ctx, id, in)
}

func (f *Frontend) groupControl(ctx context.Context, id string, in Inbound) error {
	arg := strings.TrimSpace(strings.TrimPrefix(in.Text, "/group"))
	fields := strings.Fields(arg)
	if len(fields) == 2 && fields[0] == "recover" && f.groupFields != nil {
		v, err := f.nativeGroups().Status(ctx, fields[1], in.Request.Origin)
		if err == nil && v.Chat != "" {
			text := "群已创建，群ID：" + v.Chat
			if v.State == "created" {
				text += "\n工程登记待核对；继续查询原操作，不重新建群。"
			}
			return f.finish(ctx, id, in, text)
		}
		if in.Request.Origin.Kind != "group" {
			if err != nil {
				return f.reject(ctx, id, in, "无法读取本窗口的原建群记录，没有重新创建。")
			}
			return f.finish(ctx, id, in, "建群操作状态："+v.State+"。结果不明时保留保护，不重复创建。")
		}
	}
	if len(fields) > 0 && fields[0] == "create" && f.groupFields != nil {
		name := strings.TrimSpace(strings.TrimPrefix(arg, "create"))
		if !p.ValidGroupValue("name", name) {
			return f.reject(ctx, id, in, "请说明新群的名称（不超过 100 字）。")
		}
		v, err := f.nativeGroups().Create(ctx, p.Key("group-create", f.config.ID, id), in.Request.Origin, name)
		if err != nil {
			return f.reject(ctx, id, in, "建群暂未确认；请先查询原操作状态，不要重复建群。操作："+p.Key("group-create", f.config.ID, id))
		}
		text := "建群结果尚未确认，没有重复创建。操作：" + v.Operation
		if v.State == "succeeded" || v.State == "created" {
			text = "群已创建：" + name + "\n群ID：" + v.Chat
			if v.ProjectRegistered {
				text += "\n正在按群名自动匹配所选节点上的授权工程目录，结果和实际路径会显示在群状态卡中。消息权限不足也会在该卡片给出开通入口。"
			} else if v.State == "created" {
				text += "\n工程群登记待恢复，请查询原操作；不要重新建群。"
			}
		} else if v.State == "rejected" {
			text = "飞书未允许本次建群。"
		}
		return f.finish(ctx, id, in, text)
	}
	if in.Request.Origin.Kind != "group" || f.groupFields == nil || !f.config.ProjectGroups {
		return f.reject(ctx, id, in, "当前窗口未启用群工程管理；请在已授权的工程群中操作。")
	}
	if len(fields) == 0 || fields[0] == "status" {
		return f.groupInformation(ctx, id, in)
	}
	if fields[0] == "recover" {
		op := ""
		if len(fields) == 2 {
			op = fields[1]
		} else if len(fields) > 2 {
			return f.reject(ctx, id, in, "用法：/group recover [操作ID]")
		}
		return f.recoverGroupOperation(ctx, id, in, op)
	}
	if fields[0] == "panel" {
		if len(fields) != 2 {
			return f.reject(ctx, id, in, "用法：/group panel 原状态卡消息ID，仅用于恢复未知投递。")
		}
		return f.associateGroupPanel(ctx, id, in, fields[1])
	}
	field := fields[0]
	limit := map[string]int{"name": 100, "description": 500, "announcement": 4000}[field]
	value := strings.TrimSpace(strings.TrimPrefix(arg, field))
	if limit == 0 || value == "" || utf8.RuneCountInString(value) > limit || strings.ContainsRune(value, '\x00') {
		return f.reject(ctx, id, in, "用法：/group name 群名、/group description 群描述、/group announcement 公告内容、/group status、/group recover [操作ID]。")
	}
	origin := groupRoot(in.Request.Origin)
	scope := p.Fingerprint(origin)
	if _, busy := f.groupActive.LoadOrStore(scope, true); busy {
		return f.reject(ctx, id, in, "群信息操作正在进行；任务输入和停止仍可使用，稍后用 /group status 查询。")
	}
	defer f.groupActive.Delete(scope)
	opID := p.Key("group-operation", f.config.ID, id)
	var state, raw string
	err := f.db.QueryRowContext(ctx, "SELECT state,data FROM hb_feishu_group_operations WHERE id=?", opID).Scan(&state, &raw)
	if err == nil {
		var saved groupOperation
		if json.Unmarshal([]byte(raw), &saved) != nil || saved.Origin != origin || saved.Change.Field != field || saved.Change.Value != value {
			return p.ErrConflict
		}
		return f.finish(ctx, id, in, groupOperationText(state, saved))
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var blocked bool
	if err := f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_group_operations WHERE scope=? AND state IN ('writing','unknown') AND json_extract(data,'$.change.field')=?)", scope, field).Scan(&blocked); err != nil {
		return err
	}
	if blocked {
		return f.reject(ctx, id, in, "此项群信息上次写入尚未核对，未覆盖或重复写入。请用 /group recover 核对；工程任务不受影响。")
	}
	op := groupOperation{Origin: origin, Change: p.ConversationChange{ID: opID, Field: field, Value: value}}
	// Before a write intent, a failed read has no remote side effect.
	previous, err := f.groupFields.ReadConversationField(ctx, origin, field)
	if err != nil {
		return f.reject(ctx, id, in, "群信息读取失败或权限不足，没有修改；修复后可重新说明需求。")
	}
	if previous.Name != field {
		return p.ErrUnavailable
	}
	op.Previous = previous
	if previous.Value == value {
		state = "succeeded"
		op.Result = previous
	} else {
		state = "writing"
	}
	b, _ := json.Marshal(op)
	if _, err = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_group_operations(id,scope,state,data) VALUES(?,?,?,?)", opID, scope, state, string(b)); err != nil {
		return err
	}
	if state == "writing" {
		result, writeErr := f.groupFields.WriteConversationField(ctx, origin, op.Change, previous)
		if writeErr == nil && (result.Name != field || result.Value != value) {
			writeErr = p.ErrUnavailable
		}
		state = "succeeded"
		if writeErr != nil {
			state = "unknown"
			if errors.Is(writeErr, p.ErrForbidden) || errors.Is(writeErr, p.ErrInvalid) || errors.Is(writeErr, p.ErrUnsupported) {
				state = "rejected"
			}
		} else {
			op.Result = result
		}
		b, _ = json.Marshal(op)
		if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_operations SET state=?,data=? WHERE id=?", state, string(b), opID); err != nil {
			return err
		}
	}
	return f.finish(ctx, id, in, groupOperationText(state, op))
}

func groupOperationText(state string, op groupOperation) string {
	if op.Change.Field == "create" {
		if op.Created != nil && (state == "succeeded" || state == "created") {
			return "群已创建：" + op.Created.Chat + "。"
		}
		if state == "rejected" {
			return "建群未获平台允许。"
		}
		return "建群结果尚未确认，没有重复创建。操作：" + op.Change.ID
	}
	label := map[string]string{"name": "群名", "description": "群描述", "announcement": "群公告中的工程信息"}[op.Change.Field]
	switch state {
	case "succeeded":
		return label + "已更新。"
	case "rejected":
		return label + "修改未获平台权限或支持。工程仍可使用；修复权限后可重新发起。"
	default:
		return label + "写入结果尚未确认，没有重复修改。用 /group recover 只读核对。操作：" + op.Change.ID
	}
}

func (f *Frontend) recoverGroupOperation(ctx context.Context, id string, in Inbound, operation string) error {
	scope := p.Fingerprint(groupRoot(in.Request.Origin))
	query := "SELECT id,state,data FROM hb_feishu_group_operations WHERE scope=?"
	args := []any{scope}
	if operation != "" {
		query += " AND id=?"
		args = append(args, operation)
	}
	query += " ORDER BY CASE WHEN state IN ('writing','unknown') THEN 0 ELSE 1 END,rowid DESC LIMIT 1"
	var opID, state, raw string
	err := f.db.QueryRowContext(ctx, query, args...).Scan(&opID, &state, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		var panelState string
		if panelErr := f.db.QueryRowContext(ctx, "SELECT state FROM hb_feishu_group_panels WHERE scope=?", scope).Scan(&panelState); panelErr == nil && (panelState == "unknown" || panelState == "creating") {
			return f.reject(ctx, id, in, "工程状态卡首次投递结果未知，不会自动新建第二张。确认群中原卡片后，可用 /group panel 消息ID 核验并恢复关联；其他输入和任务仍可继续。")
		}
		return f.finish(ctx, id, in, "本群没有可核对的群信息操作。")
	}
	if err != nil {
		return err
	}
	var op groupOperation
	if json.Unmarshal([]byte(raw), &op) != nil || op.Origin != groupRoot(in.Request.Origin) || op.Change.ID != opID {
		return p.ErrForbidden
	}
	if op.Change.Field == "create" {
		v, err := f.nativeGroups().Status(ctx, opID, in.Request.Origin)
		if err != nil {
			return f.reject(ctx, id, in, "原建群操作暂时无法核对，没有重复创建。")
		}
		if v.Chat != "" {
			return f.finish(ctx, id, in, "群已创建，群ID："+v.Chat)
		}
		return f.finish(ctx, id, in, groupOperationText(v.State, op))
	}
	if _, busy := f.groupActive.LoadOrStore(scope, true); busy {
		return f.finish(ctx, id, in, "群信息正在处理，稍后可查询；没有重复写入。")
	}
	defer f.groupActive.Delete(scope)
	if state == "writing" || state == "unknown" {
		observed, err := f.groupFields.ReadConversationField(ctx, op.Origin, op.Change.Field)
		if err != nil {
			return f.reject(ctx, id, in, "暂时无法核对平台当前值，保留未确认状态；可再次 /group recover，不重放写入。")
		}
		if observed.Value == op.Change.Value {
			op.Result = observed
			state = "succeeded"
			b, _ := json.Marshal(op)
			if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_operations SET state=?,data=? WHERE id=?", state, string(b), opID); err != nil {
				return err
			}
		} else {
			return f.reject(ctx, id, in, "平台当前值与请求不同，原写入仍未确认，没有重放。请先在飞书核对；其他输入和任务仍可继续。")
		}
	}
	return f.finish(ctx, id, in, groupOperationText(state, op))
}

func (f *Frontend) groupInformation(ctx context.Context, id string, in Inbound) error {
	origin := groupRoot(in.Request.Origin)
	name, err := f.groupFields.ReadConversationField(ctx, origin, "name")
	if err != nil {
		return f.reject(ctx, id, in, "暂时无法读取群信息，请检查应用的群信息权限及群内角色；工程任务仍可使用。")
	}
	text := "群名：" + name.Value
	role := map[string]string{"administrator": "管理员", "owner": "群主", "member": "成员"}[name.BotRole]
	if role != "" {
		text += "\n机器人身份：" + role
	}
	access := f.groupAccess(ctx, origin)
	if access.ReadAllKnown && access.ReadAll {
		text += "\n群消息：已开通全部消息读取，无需 @"
	} else if access.ReadAllKnown {
		text += "\n群消息：缺少 im:message.group_msg，需在当前应用开通并发布"
	}
	var panelState string
	if err := f.db.QueryRowContext(ctx, "SELECT state FROM hb_feishu_group_panels WHERE scope=?", p.Fingerprint(origin)).Scan(&panelState); err == nil {
		if panelState == "unknown" || panelState == "creating" {
			text += "\n工程状态卡首次发送尚未确认，已停止自动新建；请先在群里核对，工程输入不受影响。"
		} else {
			text += "\n工程状态卡：" + panelState + "（同一张卡随状态更新，可手动置顶）"
		}
	}
	if route := f.route(in.Request.Origin); route != nil {
		text += "\n节点：" + route.Target.Node
		if route.Binding != nil {
			text += "\n工程目录：" + route.Binding.Path
		} else {
			text += "\n尚未绑定工程目录；用 /workspaces 查看候选路径。"
		}
	}
	rows, err := f.db.QueryContext(ctx, "SELECT state,data FROM hb_feishu_group_operations WHERE scope=? ORDER BY rowid DESC LIMIT 5", p.Fingerprint(origin))
	if err != nil {
		return err
	}
	for rows.Next() {
		var state, raw string
		var op groupOperation
		if rows.Scan(&state, &raw) != nil || json.Unmarshal([]byte(raw), &op) != nil {
			rows.Close()
			return p.ErrUnavailable
		}
		text += "\n" + groupOperationText(state, op)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	return f.finish(ctx, id, in, text)
}
