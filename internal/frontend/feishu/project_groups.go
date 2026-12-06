package feishu

import (
	"context"
	"encoding/json"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type projectGroup struct {
	Origin p.Origin `json:"origin"`
	Choice string   `json:"choice"`
	Name   string   `json:"name,omitempty"`
}

// NewWithConversations composes exact enrollment permissions independently of
// the platform connection, execution provider and optional hub.
func NewWithConversations(raw []byte, factories registry.DialogueFactories, register port.ConversationRegistrar) (port.Frontend, error) {
	frontend, err := NewWithDialogue(raw, factories)
	if err == nil {
		frontend.(*runner).conversationRegistrar = register
	}
	return frontend, err
}

func (f *Frontend) projectParent(o p.Origin) *Route {
	if !f.config.ProjectGroups || o.Kind != "group" || o.Validate() != nil {
		return nil
	}
	for _, route := range f.config.Routes {
		base := route.Origin
		if base.Kind == "p2p" && base.Thread == "" && base.Frontend == o.Frontend && base.Platform == o.Platform && base.App == o.App && base.Tenant == o.Tenant && base.Actor == o.Actor {
			copy := route
			return &copy
		}
	}
	return nil
}

func groupRoot(o p.Origin) p.Origin { o.Thread = ""; return o }

func (f *Frontend) projectGroup(o p.Origin) (projectGroup, bool) {
	v, ok := f.projectGroups.Load(groupRoot(o))
	if !ok || f.projectParent(o) == nil {
		return projectGroup{}, false
	}
	return v.(projectGroup), true
}

func (f *Frontend) projectRoute(o p.Origin) *Route {
	g, ok := f.projectGroup(o)
	if !ok {
		return nil
	}
	r := f.projectParent(o)
	if g.Choice != "" && g.Choice != "default" {
		found := false
		for _, choice := range r.Targets {
			found = found || choice.ID == g.Choice
		}
		if !found {
			return nil
		}
	}
	r.Origin, r.Binding, r.AllowTopics, r.Continuous = o, nil, o.Thread == "", o.Thread != ""
	r.Session = p.ConversationSession(r.Session, groupRoot(o))
	r.Targets = append([]p.ExecutionChoice(nil), r.Targets...)
	for i := range r.Targets {
		r.Targets[i].Binding = nil
	}
	r.DefaultTarget = g.Choice
	if o.Thread != "" {
		r.Session = p.Key(r.Session, o.Thread)
		if choice, ok := f.selections.Load(p.Fingerprint(groupRoot(o))); ok {
			r.DefaultTarget = choice.(string)
		}
	}
	return r
}

func (f *Frontend) openProjectGroups(ctx context.Context) error {
	if _, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_project_groups(origin TEXT PRIMARY KEY,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hb_feishu_project_nodes(owner TEXT PRIMARY KEY,choice TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hb_feishu_project_node_changes(id TEXT PRIMARY KEY,owner TEXT NOT NULL,choice TEXT NOT NULL);`); err != nil {
		return err
	}
	nodes, err := f.db.QueryContext(ctx, "SELECT owner,choice FROM hb_feishu_project_nodes")
	if err != nil {
		return err
	}
	for nodes.Next() {
		var owner, choice string
		if nodes.Scan(&owner, &choice) != nil {
			nodes.Close()
			return p.ErrInvalid
		}
		f.projectNodes.Store(owner, choice)
	}
	err = nodes.Err()
	nodes.Close()
	if err != nil {
		return err
	}
	rows, err := f.db.QueryContext(ctx, "SELECT origin,data FROM hb_feishu_project_groups")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key, raw string
		var g projectGroup
		if rows.Scan(&key, &raw) != nil || json.Unmarshal([]byte(raw), &g) != nil || g.Origin.Validate() != nil || g.Origin.Kind != "group" || g.Origin.Thread != "" || key != p.Fingerprint(g.Origin) {
			return p.ErrInvalid
		}
		if f.projectParent(g.Origin) != nil {
			f.projectGroups.Store(g.Origin, g)
		}
	}
	return rows.Err()
}

func (f *Frontend) admitProjectGroup(ctx context.Context, e *im.P2MessageReceiveV1) error {
	if !f.config.ProjectGroups || f.conversationRegistrar == nil {
		return nil
	}
	// This origin is derived only from the verified SDK event, never chat text.
	if e == nil || e.EventV2Base == nil || e.EventV2Base.Header == nil || e.EventV2Base.Header.AppID != f.config.AppID || e.EventV2Base.Header.TenantKey == "" || e.Event == nil || e.Event.Sender == nil || e.Event.Message == nil {
		return p.ErrForbidden
	}
	s, m := e.Event.Sender, e.Event.Message
	if value(s.SenderType) != "user" || s.SenderId == nil || value(s.SenderId.OpenId) == "" || value(s.TenantKey) != "" && value(s.TenantKey) != e.EventV2Base.Header.TenantKey || value(m.ChatType) != "group" || value(m.MessageId) == "" {
		return p.ErrForbidden
	}
	o := p.Origin{Frontend: f.config.ID, Platform: "feishu", App: f.config.AppID, Tenant: e.EventV2Base.Header.TenantKey, Kind: "group", Chat: value(m.ChatId), Actor: value(s.SenderId.OpenId)}
	if _, exists := f.projectGroup(o); exists {
		return nil
	}
	parent := f.projectParent(o)
	if parent == nil {
		return p.ErrForbidden
	}
	return f.registerProjectGroup(ctx, o)
}

func (f *Frontend) registerProjectGroup(ctx context.Context, o p.Origin) error {
	parent := f.projectParent(o)
	if parent == nil || o.Thread != "" || f.conversationRegistrar == nil {
		return p.ErrForbidden
	}
	if err := f.conversationRegistrar(ctx, o); err != nil {
		return err
	}
	choice := parent.DefaultTarget
	if selected, ok := f.selections.Load(p.Fingerprint(parent.Origin)); ok {
		choice = selected.(string)
	}
	if selected, ok := f.projectNodes.Load(p.Fingerprint(parent.Origin)); ok {
		choice = selected.(string)
	}
	g := projectGroup{Origin: o, Choice: choice}
	raw, _ := json.Marshal(g)
	if _, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_project_groups(origin,data) VALUES(?,?) ON CONFLICT(origin) DO NOTHING", p.Fingerprint(o), string(raw)); err != nil {
		return err
	}
	// Read the persisted winner if concurrent first messages selected different
	// defaults. A lost acknowledgment cannot silently overwrite the group node.
	var saved string
	if err := f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_project_groups WHERE origin=?", p.Fingerprint(o)).Scan(&saved); err != nil || json.Unmarshal([]byte(saved), &g) != nil {
		return p.ErrUnavailable
	}
	f.projectGroups.Store(o, g)
	return f.queueGroupSetup(ctx, o)
}

func (f *Frontend) acceptGroupAdded(ctx context.Context, e *im.P2ChatMemberBotAddedV1) error {
	if !f.config.ProjectGroups || e == nil || e.EventV2Base == nil || e.EventV2Base.Header == nil || e.EventV2Base.Header.AppID != f.config.AppID || e.EventV2Base.Header.TenantKey == "" || e.Event == nil || e.Event.OperatorId == nil {
		return nil
	}
	v := e.Event
	if value(v.OperatorTenantKey) != "" && value(v.OperatorTenantKey) != e.EventV2Base.Header.TenantKey {
		return nil
	}
	o := p.Origin{Frontend: f.config.ID, Platform: "feishu", App: f.config.AppID, Tenant: e.EventV2Base.Header.TenantKey, Kind: "group", Chat: value(v.ChatId), Actor: value(v.OperatorId.OpenId)}
	if f.projectParent(o) == nil {
		return nil
	}
	if err := f.registerProjectGroup(ctx, o); err != nil {
		return err
	}
	return f.setProjectGroupName(ctx, o, value(v.Name))
}

func (f *Frontend) sameAdmissionScope(a, b p.Origin) bool {
	if a == b {
		return true
	}
	_, ok := f.projectGroup(a)
	return ok && groupRoot(a) == groupRoot(b)
}

// Check all threads and workers already used by this exact group. A task's
// original request remains authoritative even if its thread selected an agent
// different from the group root. A failed read preserves the directory.
func (f *Frontend) projectGroupBusy(ctx context.Context, in Inbound) (bool, error) {
	rows, err := f.db.QueryContext(ctx, `SELECT i.data,i.task_id,EXISTS(SELECT 1 FROM hb_feishu_admission_attempts a WHERE a.id=i.id)
FROM hb_feishu_ingress i WHERE (i.task_id<>'' AND NOT EXISTS(SELECT 1 FROM hb_feishu_task_views v WHERE v.task_id=i.task_id AND v.done=1)) OR (i.done=0 AND i.task_id='')`)
	if err != nil {
		return false, err
	}
	tasks := map[string]p.Request{}
	origins := map[p.Origin]bool{in.Request.Origin: true}
	unknownAdmission := false
	for rows.Next() {
		var raw, task string
		var attempted bool
		var previous Inbound
		if rows.Scan(&raw, &task, &attempted) != nil || json.Unmarshal([]byte(raw), &previous) != nil {
			rows.Close()
			return false, p.ErrUnavailable
		}
		if groupRoot(previous.Request.Origin) != groupRoot(in.Request.Origin) {
			continue
		}
		origins[previous.Request.Origin] = true
		if task != "" {
			tasks[task] = previous.Request
		} else if attempted {
			unknownAdmission = true
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || unknownAdmission {
		return unknownAdmission, err
	}
	for task, request := range tasks {
		current, err := f.client.Get(ctx, task)
		if err != nil {
			return false, err
		}
		if current.ID != task || current.Request.Origin != request.Origin || current.Request.Target != request.Target || current.Request.Workspace != request.Workspace || current.Request.Session != request.Session {
			return false, p.ErrForbidden
		}
		if !current.State.Terminal() {
			return true, nil
		}
	}
	for origin := range origins {
		if busy, err := f.handoffPending(ctx, origin); err != nil || busy {
			return busy, err
		}
	}
	return false, nil
}
