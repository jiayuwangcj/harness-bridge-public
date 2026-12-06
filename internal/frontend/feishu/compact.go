package feishu

import (
	"context"
	"encoding/json"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func compactInput(raw json.RawMessage) bool {
	var v struct {
		Operation string `json:"operation"`
	}
	return json.Unmarshal(raw, &v) == nil && v.Operation == "compact"
}

// Native maintenance uses normal task scheduling, directory/account locks and
// execution receipts. It never resumes an old engineering request to recover a
// failed send. Capability discovery stays on the existing provider interface.
func (f *Frontend) compactControl(ctx context.Context, id string, in Inbound) error {
	if in.Text != "/compact" || in.Request.WorkspacePath == "" {
		return f.reject(ctx, id, in, "请在已绑定工程的窗口发送 /compact，不附加任务内容。")
	}
	raw, err := f.agentOperation(ctx, id, in, "compact_info", map[string]any{})
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	var info struct {
		Supported bool `json:"supported"`
		Available bool `json:"available"`
	}
	if json.Unmarshal(raw, &info) != nil || !info.Supported {
		return f.agentError(ctx, id, in, p.ErrUnsupported)
	}
	if !info.Available {
		return f.reject(ctx, id, in, "当前窗口尚无可压缩的原生会话。")
	}
	child := in
	child.Command, child.Task, child.Argument = "", "", ""
	child.Management, child.Planned = false, true
	child.Request.Input = json.RawMessage(`{"text":"/compact","operation":"compact"}`)
	data, _ := json.Marshal(child)
	if _, err = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_ingress(id,kind,data) VALUES(?,'submit',?) ON CONFLICT DO NOTHING", p.Key("compact", id), string(data)); err != nil {
		return err
	}
	return f.finishChoices(ctx, id, in, "压缩已排队，完成后通知。", noticeAction{Label: "查看任务", Command: "/ps"})
}
