package feishu

import (
	"context"
	"encoding/json"
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (f *Frontend) pluginsControl(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) == 0 {
		args = []string{"list"}
	}
	value := map[string]string{"action": args[0]}
	valid := false
	switch args[0] {
	case "list":
		valid = len(args) == 1
	case "search":
		valid = len(args) > 1
		value["query"] = strings.Join(args[1:], " ")
	case "install":
		valid = len(args) == 3
		if valid {
			value["name"] = args[1]
			value["version"] = args[2]
		}
	case "enable", "disable":
		valid = len(args) == 2
		if valid {
			value["name"] = args[1]
		}
	case "status", "recover":
		valid = len(args) == 2
		if valid {
			value["operation"] = args[1]
		}
	}
	if !valid {
		return f.reject(ctx, id, in, "用法：/plugins [list|search 关键词|install npm包名 精确版本|enable 包名|disable 包名|status 操作ID|recover 操作ID]。安装在后续任务生效；丢响应请查原操作，避免再次安装。")
	}
	raw, err := f.agentOperation(ctx, id, in, "plugins", value)
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	if !json.Valid(raw) {
		return f.agentError(ctx, id, in, p.ErrUnavailable)
	}
	return f.finish(ctx, id, in, "插件管理结果（保存配置不等于当前运行已加载）：\n"+string(raw))
}

// Optional extension I/O has its own small worker pool. A catalogue timeout
// cannot hold stop/steer, receipt delivery or another fresh status caller.
func (f *Frontend) PluginsOnce(ctx context.Context) error {
	rows, err := f.db.QueryContext(ctx, "SELECT id,data FROM hb_feishu_ingress WHERE kind='plugin_control' AND done=0 ORDER BY rowid LIMIT 128")
	if err != nil {
		return err
	}
	type item struct {
		id string
		in Inbound
	}
	var items []item
	for rows.Next() {
		var id, raw string
		if err = rows.Scan(&id, &raw); err != nil {
			break
		}
		var in Inbound
		if json.Unmarshal([]byte(raw), &in) != nil {
			err = p.ErrInvalid
			break
		}
		items = append(items, item{id, in})
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	for _, v := range items {
		if _, busy := f.pluginActive.LoadOrStore(v.id, true); busy {
			continue
		}
		deferred := false
		func() {
			defer f.pluginActive.Delete(v.id)
			if !f.authorized(v.in.Request) {
				err = f.discard(ctx, v.id)
				return
			}
			fields := strings.Fields(v.in.Text)
			if len(fields) > 1 && (fields[1] == "install" || fields[1] == "enable" || fields[1] == "disable") {
				var blocked bool
				blocked, err = f.ingressBarrier(ctx, v.id, v.in, false)
				if err != nil || blocked {
					deferred = err == nil && blocked
					return
				}
			}
			if route := f.route(v.in.Request.Origin); route != nil {
				applyWorkspaceRoute(&v.in, *route)
			}
			err = f.executeControl(ctx, v.id, v.in)
		}()
		if deferred {
			continue
		}
		return err
	}
	return nil
}
