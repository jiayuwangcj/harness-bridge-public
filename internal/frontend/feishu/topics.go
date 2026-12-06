package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"sync/atomic"
)

type TopicSender func(context.Context, Inbound, string) (string, error)

func topicSender(send sdkReply) TopicSender {
	return func(ctx context.Context, in Inbound, id string) (string, error) {
		ctx = context.WithValue(ctx, peerSendKey{}, new(atomic.Int32))
		body := im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(renderMessageCard("工程话题："+in.Request.Workspace+"。后续消息在此话题中使用独立会话；话题可见性仍遵循所在群权限。", 6)).Uuid(p.Key("topic", id)[:32]).ReplyInThread(true).Build()
		resp, e := send(ctx, im.NewReplyMessageReqBuilder().MessageId(in.Message).Body(body).Build())
		if e != nil {
			return "", p.ErrUnavailable
		}
		if resp == nil || !resp.Success() || resp.Data == nil || value(resp.Data.ThreadId) == "" {
			return "", p.ErrUnavailable
		}
		return value(resp.Data.ThreadId), nil
	}
}
func (f *Frontend) baseRoute(o p.Origin) *Route {
	for _, r := range f.config.Routes {
		if r.Origin == o {
			copy := r
			return &copy
		}
	}
	if r := f.projectRoute(o); r != nil {
		return r
	}
	if v, ok := f.topics.Load(o); ok {
		r := v.(Route)
		if f.topicAuthorized(r) {
			root := r.Origin
			root.Thread = ""
			for _, base := range f.config.Routes {
				if base.Origin == root {
					r.Targets = base.Targets
					break
				}
			}
			return &r
		}
	}
	return nil
}
func (f *Frontend) topicAuthorized(r Route) bool {
	root := r.Origin
	root.Thread = ""
	for _, base := range f.config.Routes {
		if base.AllowTopics && base.Origin.Kind == "group" && base.Origin == root && r.Target == base.Target && r.Workspace == base.Workspace && r.Session == p.Key(base.Session, r.Origin.Thread) {
			return true
		}
	}
	return false
}
func (f *Frontend) openTopics(ctx context.Context) error {
	_, e := f.db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS hb_feishu_topics(id TEXT PRIMARY KEY,state TEXT NOT NULL,data TEXT NOT NULL)")
	if e != nil {
		return e
	}
	rows, e := f.db.QueryContext(ctx, "SELECT data FROM hb_feishu_topics WHERE state='configured'")
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var raw string
		var r Route
		if rows.Scan(&raw) != nil || json.Unmarshal([]byte(raw), &r) != nil {
			return p.ErrInvalid
		}
		if f.topicAuthorized(r) {
			f.topics.Store(r.Origin, r)
		}
	}
	return rows.Err()
}
func (f *Frontend) createTopic(ctx context.Context, id string, in Inbound) error {
	base := f.baseRoute(in.Request.Origin)
	if base == nil || !base.AllowTopics || base.Origin.Kind != "group" || base.Origin.Thread != "" || f.topic == nil {
		return f.finish(ctx, id, in, "当前窗口已绑定工作区，但未获创建新话题的权限；没有创建话题。")
	}
	var state, raw string
	e := f.db.QueryRowContext(ctx, "SELECT state,data FROM hb_feishu_topics WHERE id=?", id).Scan(&state, &raw)
	if e == nil {
		if state == "configured" {
			return f.finish(ctx, id, in, "话题及独立会话绑定已保存。请先在新话题用 /workspace 显式绑定工作路径，再发送任务。")
		}
		return f.finish(ctx, id, in, "此前创建结果尚未确认，请先在平台核对；不会重复创建。")
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	encoded, _ := json.Marshal(base)
	if _, e = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_topics(id,state,data) VALUES(?,'creating',?)", id, string(encoded)); e != nil {
		return e
	}
	thread, e := f.topic(ctx, in, id)
	if e != nil || thread == "" {
		_, _ = f.db.ExecContext(context.WithoutCancel(ctx), "UPDATE hb_feishu_topics SET state='unknown' WHERE id=?", id)
		return f.finish(ctx, id, in, "话题创建尚未确认，请先在平台核对；没有自动重试。")
	}
	r := *base
	r.AllowTopics = false
	r.Continuous = true
	r.Origin.Thread = thread
	r.Session = p.Key(base.Session, thread)
	encoded, _ = json.Marshal(r)
	if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_topics SET state='configured',data=? WHERE id=?", string(encoded), id); e != nil {
		return e
	}
	f.topics.Store(r.Origin, r)
	if choice, ok := f.selections.Load(p.Fingerprint(base.Origin)); ok {
		if _, e = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_targets(origin,choice) VALUES(?,?) ON CONFLICT DO NOTHING", p.Fingerprint(r.Origin), choice.(string)); e != nil {
			return e
		}
		f.selections.Store(p.Fingerprint(r.Origin), choice)
	}
	return f.finish(ctx, id, in, "话题与独立会话绑定已保存。请先在新话题用 /workspace 显式绑定工作路径，再发送任务；成员可见性遵循群权限。")
}
