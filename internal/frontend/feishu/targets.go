package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"strings"
)

func (f *Frontend) openTargets(ctx context.Context) error {
	_, e := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_targets(origin TEXT PRIMARY KEY,choice TEXT NOT NULL); CREATE TABLE IF NOT EXISTS hb_feishu_target_changes(id TEXT PRIMARY KEY,choice TEXT NOT NULL);`)
	if e != nil {
		return e
	}
	rows, e := f.db.QueryContext(ctx, "SELECT origin,choice FROM hb_feishu_targets")
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var o, id string
		if e = rows.Scan(&o, &id); e != nil {
			return e
		}
		f.selections.Store(o, id)
	}
	return rows.Err()
}
func (f *Frontend) route(o p.Origin) *Route {
	r := f.baseRoute(o)
	if r == nil {
		return nil
	}
	selected := r.DefaultTarget
	if v, ok := f.selections.Load(p.Fingerprint(o)); ok {
		selected = v.(string)
	}
	if selected != "" && selected != "default" {
		for _, choice := range r.Targets {
			if choice.ID == selected {
				r.Target = choice.Target
				r.Workspaces = choice.Workspaces
				r.Binding = choice.Binding
				r.Session = f.targetSession(*r, choice.Target)
				break
			}
		}
	}
	if b := f.workspaceBinding(o, *r); b != nil {
		if b.Workspace != r.Workspace {
			r.Session = p.WorkspaceSession(r.Session, b.Workspace)
		}
		r.Workspace = b.Workspace
		r.Binding = b
	} else {
		r.Binding = nil
	}
	return r
}
func bindingCommand(command string) bool {
	command = canonicalAgentCommand(command)
	return command == "/workspace" || command == "/path" || command == "/model" || command == "/bind" || command == "/reset" || command == "/topic" || command == "/target"
}

func (f *Frontend) ingressBarrier(ctx context.Context, id string, in Inbound, submit bool) (bool, error) {
	rows, e := f.db.QueryContext(ctx, "SELECT kind,data FROM hb_feishu_ingress WHERE done=0 AND rowid<(SELECT rowid FROM hb_feishu_ingress WHERE id=?) ORDER BY rowid", id)
	if e != nil {
		return false, e
	}
	defer rows.Close()
	for rows.Next() {
		var kind, raw string
		if e = rows.Scan(&kind, &raw); e != nil {
			return false, e
		}
		var previous Inbound
		if json.Unmarshal([]byte(raw), &previous) != nil {
			return false, p.ErrInvalid
		}
		if !f.sameAdmissionScope(previous.Request.Origin, in.Request.Origin) {
			continue
		}
		if kind == "handoff" || kind == "dialogue" || kind == "control" && bindingCommand(previous.Command) || !submit && kind == "submit" {
			return true, nil
		}
	}
	return false, rows.Err()
}
func (f *Frontend) selectTarget(ctx context.Context, id string, in Inbound, args []string) error {
	base := f.baseRoute(in.Request.Origin)
	if base == nil {
		return p.ErrForbidden
	}
	current := base.DefaultTarget
	if current == "" {
		current = "default"
	}
	if v, ok := f.selections.Load(p.Fingerprint(in.Request.Origin)); ok {
		current = v.(string)
	}
	if len(args) == 0 {
		choices := f.availableAgentChoices(ctx, id, in)
		currentLabel := current
		for _, v := range choices {
			if v.ID == current {
				currentLabel = agentLabel(v)
			}
		}
		lines := []string{"当前 Agent：" + currentLabel}
		var actions []noticeAction
		for _, v := range choices {
			lines = append(lines, agentLabel(v))
			actions = append(actions, noticeAction{Label: agentButtonLabel(v), Command: "/target " + v.ID})
		}
		return f.finishChoices(ctx, id, in, strings.Join(lines, "\n"), actions...)
	}
	if len(args) != 1 {
		return f.reject(ctx, id, in, "用法：/agent cc|cx|cu|agy，或已授权的完整代号。")
	}
	if f.config.AgentHandoff {
		h, _, err := f.loadHandoff(ctx, id)
		if err == nil {
			if h.Source.Request.Origin != in.Request.Origin || h.Source.Text != in.Text {
				return p.ErrConflict
			}
			return f.startHandoff(ctx, id, in, h.Choice)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	var previous string
	e := f.db.QueryRowContext(ctx, "SELECT choice FROM hb_feishu_target_changes WHERE id=?", id).Scan(&previous)
	if e == nil {
		label := previous
		for _, v := range f.configuredAgentChoices(in.Request.Origin) {
			if v.ID == previous {
				label = agentLabel(v)
			}
		}
		if _, state, err := f.loadHandoff(ctx, id); err == nil && state == "applied" {
			return f.finish(ctx, id, in, "已切换到 "+label+"，历史已交接。")
		}
		return f.finish(ctx, id, in, "当前 Agent："+label+"。")
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	choices := f.availableAgentChoices(ctx, id, in)
	selected, e := resolveAgentChoice(args[0], choices, in.Request.Target)
	if errors.Is(e, p.ErrNotFound) {
		return f.rejectChoices(ctx, id, in, "该 Agent 未获授权或当前工程不可访问；可用 /agent 查看。", noticeAction{Label: "选择 Agent", Command: "/target"})
	}
	if errors.Is(e, p.ErrConflict) {
		return f.rejectChoices(ctx, id, in, "该 Agent 在当前工程有多个可用实例，请使用完整代号。", noticeAction{Label: "选择 Agent", Command: "/target"})
	}
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	selectedID := selected.ID
	if selectedID == current {
		return f.finish(ctx, id, in, "当前 Agent："+agentLabel(*selected))
	}
	dest, e := f.agentDestination(in, *selected)
	if e != nil {
		return f.reject(ctx, id, in, agentWorkspaceRestriction)
	}
	if f.config.AgentHandoff && in.Request.WorkspacePath != "" {
		return f.startHandoff(ctx, id, in, selectedID)
	}
	if in.Request.WorkspacePath != "" {
		if e = f.checkAgentWorkspace(ctx, id, in, dest); e != nil {
			if errors.Is(e, p.ErrForbidden) {
				return f.reject(ctx, id, in, agentWorkspaceRestriction)
			}
			return f.agentError(ctx, id, in, e)
		}
		if busy, err := f.sessionBusy(ctx, p.Key(id, "destination-idle"), dest); err != nil {
			return f.agentError(ctx, id, in, err)
		} else if busy {
			return f.rejectChoices(ctx, id, in, "目标任务未结束或待核对，暂未切换。", noticeAction{Label: "查看状态", Command: "/status"}, noticeAction{Label: "故障恢复", Command: "/recover"})
		}
	}
	busy, e := f.sessionBusy(ctx, id, in)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	if busy {
		return f.rejectChoices(ctx, id, in, "当前任务未结束或待核对，暂未切换。", noticeAction{Label: "查看任务", Command: "/ps"}, noticeAction{Label: "故障恢复", Command: "/recover"})
	}
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var binding *p.WorkspaceBinding
	if in.Request.WorkspacePath != "" {
		binding = &p.WorkspaceBinding{Workspace: dest.Request.Workspace, Path: dest.Request.WorkspacePath}
		raw, _ := json.Marshal(binding)
		if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_workspaces(scope,data) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET data=excluded.data", f.bindingKey(in.Request.Origin, selected.Target), string(raw)); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_targets(origin,choice) VALUES(?,?) ON CONFLICT(origin) DO UPDATE SET choice=excluded.choice", p.Fingerprint(in.Request.Origin), selectedID); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_target_changes(id,choice) VALUES(?,?)", id, selectedID); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	if binding != nil {
		f.workspaceBindings.Store(f.bindingKey(in.Request.Origin, selected.Target), *binding)
	}
	f.selections.Store(p.Fingerprint(in.Request.Origin), selectedID)
	return f.finish(ctx, id, in, "已切换到 "+agentLabel(*selected)+"，下一条消息生效。")
}

func (f *Frontend) targetSession(r Route, target p.Target) string {
	if r.Origin.Thread != "" {
		root := r.Origin
		root.Thread = ""
		if base := f.projectRoute(root); base != nil && r.Session == p.Key(base.Session, r.Origin.Thread) {
			return p.Key(p.ChoiceSession(base.Session, target), r.Origin.Thread)
		}
		for _, base := range f.config.Routes {
			if base.AllowTopics && base.Origin == root && r.Session == p.Key(base.Session, r.Origin.Thread) {
				return p.Key(p.ChoiceSession(base.Session, target), r.Origin.Thread)
			}
		}
	}
	return p.ChoiceSession(r.Session, target)
}
