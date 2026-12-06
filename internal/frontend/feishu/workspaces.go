package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"path/filepath"
	"strings"
	"time"
)

func validBinding(b *p.WorkspaceBinding, primary string, allowed []string) bool {
	if b == nil {
		return true
	}
	if !filepath.IsAbs(b.Path) || filepath.Clean(b.Path) != b.Path {
		return false
	}
	if p.WorkspaceAuthorized(primary, b.Workspace, b.Path) {
		return true
	}
	for _, id := range allowed {
		if p.WorkspaceAuthorized(id, b.Workspace, b.Path) {
			return true
		}
	}
	return false
}
func validRouteBindings(r Route) bool {
	if len(r.Workspaces) > 32 || !validBinding(r.Binding, r.Workspace, r.Workspaces) {
		return false
	}
	for _, v := range r.Targets {
		if len(v.Workspaces) > 32 || !p.ValidWorkspaces(r.Workspace, v.Workspaces) || !validBinding(v.Binding, r.Workspace, v.Workspaces) {
			return false
		}
	}
	return true
}
func workspaceKey(o p.Origin, t p.Target) string { return p.Key(p.Fingerprint(o), p.Fingerprint(t)) }
func (f *Frontend) bindingKey(o p.Origin, t p.Target) string {
	if _, ok := f.projectGroup(o); ok {
		return p.Key("project-group", p.Fingerprint(groupRoot(o)))
	}
	return workspaceKey(o, t)
}
func (f *Frontend) openWorkspaceBindings(ctx context.Context) error {
	_, e := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_workspaces(scope TEXT PRIMARY KEY,data TEXT NOT NULL); CREATE TABLE IF NOT EXISTS hb_feishu_workspace_changes(id TEXT PRIMARY KEY,data TEXT NOT NULL);`)
	if e != nil {
		return e
	}
	rows, e := f.db.QueryContext(ctx, "SELECT scope,data FROM hb_feishu_workspaces")
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var key, raw string
		var b p.WorkspaceBinding
		if rows.Scan(&key, &raw) != nil || json.Unmarshal([]byte(raw), &b) != nil || !filepath.IsAbs(b.Path) || b.Workspace == "" {
			return p.ErrInvalid
		}
		f.workspaceBindings.Store(key, b)
	}
	return rows.Err()
}
func (f *Frontend) workspaceBinding(o p.Origin, r Route) *p.WorkspaceBinding {
	if v, ok := f.workspaceBindings.Load(f.bindingKey(o, r.Target)); ok {
		b := v.(p.WorkspaceBinding)
		if validBinding(&b, r.Workspace, r.Workspaces) {
			return &b
		}
	}
	if validBinding(r.Binding, r.Workspace, r.Workspaces) {
		return r.Binding
	}
	return nil
}
func (f *Frontend) executionRoute(o p.Origin, t p.Target) *Route {
	r := f.baseRoute(o)
	if r == nil {
		return nil
	}
	if r.Target == t {
		return r
	}
	for _, v := range r.Targets {
		if v.Target == t {
			r.Target = t
			r.Session = f.targetSession(*r, t)
			r.Workspaces = v.Workspaces
			r.Binding = v.Binding
			return r
		}
	}
	return nil
}
func (f *Frontend) authorizedWorkspace(base Route, r p.Request) bool {
	route := f.executionRoute(base.Origin, r.Target)
	if route == nil {
		return false
	}
	if route.Workspace == r.Workspace && route.Session == r.Session {
		return true
	}
	for _, id := range append([]string{route.Workspace}, route.Workspaces...) {
		if p.WorkspaceAuthorized(id, r.Workspace, r.WorkspacePath) && p.WorkspaceSession(route.Session, r.Workspace) == r.Session {
			return true
		}
	}
	return false
}
func applyWorkspaceRoute(in *Inbound, r Route) {
	in.Request.Target = r.Target
	in.Request.Workspace = r.Workspace
	in.Request.Session = r.Session
	in.Request.WorkspacePath = ""
	if r.Binding != nil {
		in.Request.WorkspacePath = r.Binding.Path
	}
}
func (f *Frontend) sessionBusy(ctx context.Context, id string, in Inbound) (bool, error) {
	raw, e := f.agentOperation(ctx, id, in, "session_busy", map[string]any{})
	if e != nil {
		return false, e
	}
	var status struct {
		Busy bool `json:"busy"`
	}
	if json.Unmarshal(raw, &status) != nil {
		return false, p.ErrUnavailable
	}
	return status.Busy, nil
}

type workspaceInfo struct {
	Recursive bool   `json:"recursive,omitempty"`
	Workspace string `json:"workspace"`
	Path      string `json:"path"`
	Resource  string `json:"resource,omitempty"`
}

func (f *Frontend) workspaceInfos(ctx context.Context, id string, in Inbound) ([]workspaceInfo, error) {
	r := f.executionRoute(in.Request.Origin, in.Request.Target)
	if r == nil {
		return nil, p.ErrForbidden
	}
	ids := append([]string{r.Workspace}, r.Workspaces...)
	if len(ids) > 33 {
		return nil, p.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	type result struct {
		Index int
		Info  workspaceInfo
		Err   error
	}
	results := make(chan result, len(ids))
	for index, workspace := range ids {
		go func(index int, workspace string) {
			current := in
			current.Request.Workspace = workspace
			current.Request.WorkspacePath = ""
			current.Request.Session = r.Session
			if workspace != r.Workspace {
				current.Request.Session = p.WorkspaceSession(r.Session, workspace)
			}
			raw, e := f.agentOperation(ctx, p.Key(id, workspace), current, "workspaces", map[string]any{})
			var info workspaceInfo
			if e == nil {
				if json.Unmarshal(raw, &info) != nil || info.Workspace != workspace || !filepath.IsAbs(info.Path) {
					e = p.ErrUnavailable
				}
			}
			results <- result{index, info, e}
		}(index, workspace)
	}
	list := make([]workspaceInfo, len(ids))
	var first error
	for range ids {
		v := <-results
		if v.Err != nil {
			if first == nil {
				first = v.Err
			}
		} else {
			list[v.Index] = v.Info
		}
	}
	return list, first
}
func (f *Frontend) showWorkspaces(ctx context.Context, id string, in Inbound) error {
	list, e := f.workspaceInfos(ctx, id, in)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	lines := []string{"选择工作目录："}
	var actions []noticeAction
	for _, v := range list {
		suffix := ""
		if v.Recursive {
			suffix = "（含所有子目录，可直接绑定绝对路径）"
		}
		lines = append(lines, v.Workspace+" · "+v.Path+suffix)
		actions = append(actions, noticeAction{Label: v.Workspace, Command: "/workspace " + v.Path})
	}
	return f.finishChoices(ctx, id, in, strings.Join(lines, "\n"), actions...)
}
func (f *Frontend) selectWorkspace(ctx context.Context, id string, in Inbound, arg string) error {
	if arg == "" {
		route := f.route(in.Request.Origin)
		if route == nil || route.Binding == nil {
			return f.unboundNotice(ctx, id, in)
		}
		return f.finish(ctx, id, in, "工作路径："+route.Binding.Path+"\n工作区："+route.Binding.Workspace+"\n执行节点："+route.Target.Node)
	}
	if _, project := f.projectGroup(in.Request.Origin); project {
		if in.Request.Origin.Thread != "" {
			return f.reject(ctx, id, in, "本话题继承群的工程目录。请回到群主聊天切换工程，话题不能单独更换目录。")
		}
		lock := f.admissionLock(in.Request.Origin)
		if !lock.TryLock() {
			return f.reject(ctx, id, in, "群内任务正在入队或切换，请稍后查询；目录保持不变。")
		}
		defer lock.Unlock()
		if busy, err := f.projectGroupBusy(ctx, in); err != nil {
			return f.agentError(ctx, id, in, err)
		} else if busy {
			return f.reject(ctx, id, in, "群内仍有排队、运行、交接或待核对任务，工程目录保持不变。请先处理对应话题中的任务。")
		}
	}
	var previous string
	e := f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_workspace_changes WHERE id=?", id).Scan(&previous)
	if e == nil {
		var b p.WorkspaceBinding
		if json.Unmarshal([]byte(previous), &b) != nil {
			return p.ErrInvalid
		}
		return f.finish(ctx, id, in, "工作路径已绑定："+b.Path)
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	list, e := f.workspaceInfos(ctx, id, in)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	selected, e := f.resolveWorkspaceOption(ctx, id, in, arg, list)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	if selected == nil {
		return f.rejectChoices(ctx, id, in, "该目录未获授权，暂未切换。", noticeAction{Label: "选择目录", Command: "/workspaces"})
	}
	busy, e := f.sessionBusy(ctx, id, in)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	if busy {
		return f.reject(ctx, id, in, "当前目录仍有未结束或待核对的任务，请先处理后再更换工作路径。")
	}
	b := p.WorkspaceBinding{Workspace: selected.Workspace, Path: selected.Path}
	raw, _ := json.Marshal(b)
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_workspaces(scope,data) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET data=excluded.data", f.bindingKey(in.Request.Origin, in.Request.Target), string(raw)); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_workspace_changes(id,data) VALUES(?,?)", id, string(raw)); e != nil {
		return e
	}
	if e = f.queueGroupPanel(ctx, tx, in); e != nil {
		return e
	}
	if e = tx.Commit(); e != nil {
		return e
	}
	f.workspaceBindings.Store(f.bindingKey(in.Request.Origin, in.Request.Target), b)
	applyWorkspaceRoute(&in, *f.route(in.Request.Origin))
	waiting, e := f.ensureSessionSelection(ctx, id, in, false)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	text := "工作目录：" + b.Path
	if waiting {
		text += "\n请选择历史会话或新建会话。"
	}
	return f.finish(ctx, id, in, text)
}
