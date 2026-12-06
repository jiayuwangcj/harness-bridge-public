package feishu

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (f *Frontend) projectNodeChoices(o p.Origin) []p.ExecutionChoice {
	if !f.config.ProjectGroups || o.Kind != "p2p" || o.Thread != "" {
		return nil
	}
	base := f.baseRoute(o)
	if base == nil {
		return nil
	}
	return append([]p.ExecutionChoice{{ID: "default", Target: base.Target, Workspaces: base.Workspaces}}, base.Targets...)
}

// This preference selects a node for future groups. It is intentionally
// independent of the private conversation's directory and running task.
func (f *Frontend) selectProjectNode(ctx context.Context, id string, in Inbound, args []string) error {
	choices := f.projectNodeChoices(in.Request.Origin)
	if len(choices) == 0 {
		return f.reject(ctx, id, in, "请在已配对机器人的私聊设置新工程群的默认节点；现有群的工程目录和任务保持原状态。")
	}
	key := p.Fingerprint(in.Request.Origin)
	if len(args) == 0 {
		selected := "跟随首次建群时的当前 Agent"
		if v, ok := f.projectNodes.Load(key); ok {
			selected = v.(string)
		}
		lines := []string{"新工程群默认节点：" + selected}
		var actions []noticeAction
		for _, choice := range choices {
			lines = append(lines, choice.ID+" · "+choice.Target.Node+" / "+choice.Target.Provider)
			actions = append(actions, noticeAction{Label: choice.ID, Command: "/node " + choice.ID})
		}
		return f.finishChoices(ctx, id, in, strings.Join(lines, "\n"), actions...)
	}
	if len(args) != 1 {
		return f.reject(ctx, id, in, "用法：/node 节点名或 Agent 代号；也可用 / 开头说明新工程群应使用哪个节点。")
	}
	var selected *p.ExecutionChoice
	for _, choice := range choices {
		if choice.ID == args[0] {
			copy := choice
			selected = &copy
			break
		}
	}
	if selected == nil {
		for _, choice := range choices {
			if choice.Target.Node == args[0] {
				copy := choice
				selected = &copy
				break
			}
		}
	}
	if selected == nil {
		return f.reject(ctx, id, in, "该节点未获机器人授权。用 /node 查看实际候选项。")
	}
	var previousOwner, previousChoice string
	err := f.db.QueryRowContext(ctx, "SELECT owner,choice FROM hb_feishu_project_node_changes WHERE id=?", id).Scan(&previousOwner, &previousChoice)
	if err == nil {
		if previousOwner != key || previousChoice != selected.ID {
			return p.ErrConflict
		}
		return f.finish(ctx, id, in, "新工程群默认节点已保存："+selected.Target.Node+"。既有群、私聊和进行中的任务保持原状态。")
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_project_nodes(owner,choice) VALUES(?,?) ON CONFLICT(owner) DO UPDATE SET choice=excluded.choice", key, selected.ID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_project_node_changes(id,owner,choice) VALUES(?,?,?)", id, key, selected.ID); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	f.projectNodes.Store(key, selected.ID)
	return f.finish(ctx, id, in, "新工程群默认节点已设置："+selected.Target.Node+"。拉群后可分别选择工程目录；既有群、私聊和进行中的任务保持原状态。")
}
