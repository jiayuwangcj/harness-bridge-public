package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (f *Frontend) openGroupSetups(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_group_setups(scope TEXT PRIMARY KEY,origin TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'pending',access TEXT NOT NULL DEFAULT '{}',updated BIGINT NOT NULL DEFAULT 0);`)
	if err != nil {
		return err
	}
	var all []p.Origin
	f.projectGroups.Range(func(k, v any) bool { all = append(all, v.(projectGroup).Origin); return true })
	for _, o := range all {
		if err = f.queueGroupSetup(ctx, o); err != nil {
			return err
		}
		if err = f.restoreGroupCreationName(ctx, o); err != nil {
			return err
		}
	}
	return nil
}
func (f *Frontend) queueGroupSetup(ctx context.Context, o p.Origin) error {
	raw, _ := json.Marshal(groupRoot(o))
	_, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_group_setups(scope,origin) VALUES(?,?) ON CONFLICT DO NOTHING", p.Fingerprint(groupRoot(o)), string(raw))
	return err
}
func (f *Frontend) registerCreatedProjectGroup(ctx context.Context, o p.Origin) error {
	if err := f.registerProjectGroup(ctx, o); err != nil {
		return err
	}
	return f.restoreGroupCreationName(ctx, o)
}
func (f *Frontend) restoreGroupCreationName(ctx context.Context, o p.Origin) error {
	g, ok := f.projectGroup(o)
	if !ok {
		return p.ErrForbidden
	}
	if g.Name != "" {
		return nil
	}
	rows, err := f.db.QueryContext(ctx, "SELECT data FROM hb_feishu_group_operations WHERE json_extract(data,'$.change.field')='create' AND json_extract(data,'$.created.chat')=? ORDER BY rowid DESC", o.Chat)
	if err != nil {
		return err
	}
	var name string
	for rows.Next() {
		var raw string
		var r groupops.Record
		if rows.Scan(&raw) != nil || json.Unmarshal([]byte(raw), &r) != nil {
			rows.Close()
			return p.ErrUnavailable
		}
		if r.Created != nil && *r.Created == o {
			name = r.Change.Value
			break
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if name == "" {
		return nil
	}
	return f.setProjectGroupName(ctx, o, name)
}

func (f *Frontend) setProjectGroupName(ctx context.Context, o p.Origin, name string) error {
	g, ok := f.projectGroup(o)
	if !ok {
		return p.ErrForbidden
	}
	if name == "" || g.Name != "" {
		return nil
	}
	g.Name = name
	raw, _ := json.Marshal(g)
	if _, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_project_groups SET data=? WHERE origin=?", string(raw), p.Fingerprint(o)); err != nil {
		return err
	}
	f.projectGroups.Store(o, g)
	return nil
}

func (f *Frontend) groupSetupInput(o p.Origin) (Inbound, error) {
	r := f.route(groupRoot(o))
	if r == nil {
		return Inbound{}, p.ErrForbidden
	}
	in := Inbound{Request: p.Request{Version: p.Version, RequestID: p.Key("group-setup", p.Fingerprint(o)), Origin: groupRoot(o), Target: r.Target, Workspace: r.Workspace, Session: r.Session}}
	if r.Binding != nil {
		in.Request.WorkspacePath = r.Binding.Path
	}
	return in, nil
}

// Exact, unique matches against host-reported workspaces only. A chat name is
// a project hint, never an arbitrary filesystem path or cross-node migration.
func groupWorkspaceMatch(name string, options []workspaceInfo) *workspaceInfo {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		return nil
	}
	var found *workspaceInfo
	for _, v := range options {
		if key != strings.ToLower(v.Workspace) && key != strings.ToLower(v.Path) && key != strings.ToLower(filepath.Base(v.Path)) {
			continue
		}
		if found != nil {
			return nil
		}
		copy := v
		found = &copy
	}
	return found
}

func (f *Frontend) bindGroupFromName(ctx context.Context, o p.Origin, name string) (bool, error) {
	in, err := f.groupSetupInput(o)
	if err != nil {
		return false, err
	}
	if in.Request.WorkspacePath != "" {
		return true, nil
	}
	options, err := f.workspaceInfos(ctx, "group-auto-bind", in)
	if err != nil {
		return false, err
	}
	selected, err := f.resolveWorkspaceOption(ctx, "group-auto-bind", in, name, options)
	if err != nil {
		return false, err
	}
	if selected == nil {
		return false, nil
	}
	lock := f.admissionLock(o)
	if !lock.TryLock() {
		return false, p.ErrConflict
	}
	defer lock.Unlock()
	current := f.route(o)
	if current == nil {
		return false, p.ErrForbidden
	}
	if current.Binding != nil {
		return true, nil
	}
	if current.Target != in.Request.Target {
		return false, p.ErrConflict
	}
	if busy, err := f.projectGroupBusy(ctx, in); err != nil {
		return false, err
	} else if busy {
		return false, p.ErrConflict
	}
	if busy, err := f.sessionBusy(ctx, "group-auto-bind", in); err != nil {
		return false, err
	} else if busy {
		return false, p.ErrConflict
	}
	b := p.WorkspaceBinding{Workspace: selected.Workspace, Path: selected.Path}
	raw, _ := json.Marshal(b)
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_workspaces(scope,data) VALUES(?,?) ON CONFLICT DO NOTHING", f.bindingKey(o, in.Request.Target), string(raw)); err != nil {
		return false, err
	}
	// If an earlier commit lost its local acknowledgment, load the persisted
	// winner rather than replacing a binding or starting any engineering work.
	var saved string
	if err = tx.QueryRowContext(ctx, "SELECT data FROM hb_feishu_workspaces WHERE scope=?", f.bindingKey(o, in.Request.Target)).Scan(&saved); err != nil || json.Unmarshal([]byte(saved), &b) != nil {
		return false, p.ErrUnavailable
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_workspace_changes(id,data) VALUES(?,?) ON CONFLICT DO NOTHING", p.Key("group-auto-bind", p.Fingerprint(o)), saved); err != nil {
		return false, err
	}
	if err = f.queueGroupPanel(ctx, tx, in); err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	f.workspaceBindings.Store(f.bindingKey(o, in.Request.Target), b)
	return true, nil
}

// Initialization and permission reads run independently of ingress, controls,
// engineering queues and the original agent. No model or mutation is retried.
func (f *Frontend) GroupSetupsOnce(ctx context.Context) error {
	if !f.config.ProjectGroups {
		return nil
	}
	var scope, raw, state string
	err := f.db.QueryRowContext(ctx, "SELECT scope,origin,state FROM hb_feishu_group_setups WHERE updated<? ORDER BY updated LIMIT 1", time.Now().Add(-30*time.Second).UnixMilli()).Scan(&scope, &raw, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, busy := f.groupSetupActive.LoadOrStore(scope, true); busy {
		return nil
	}
	defer f.groupSetupActive.Delete(scope)
	var o p.Origin
	if json.Unmarshal([]byte(raw), &o) != nil || p.Fingerprint(o) != scope {
		return p.ErrInvalid
	}
	g, ok := f.projectGroup(o)
	if !ok {
		return nil
	}
	if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_setups SET updated=? WHERE scope=?", time.Now().UnixMilli(), scope); err != nil {
		return err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	access := p.ConversationAccess{BotRole: "unknown", Name: g.Name}
	if reader, ok := f.groupFields.(port.ConversationAccessReader); ok {
		observed, _ := reader.ReadConversationAccess(readCtx, o)
		if observed.Name != "" {
			access.Name = observed.Name
		}
		if observed.BotRole != "" {
			access.BotRole = observed.BotRole
		}
		access.ReadAll, access.ReadAllKnown = observed.ReadAll, observed.ReadAllKnown
	} else if f.groupFields != nil {
		if name, err := f.groupFields.ReadConversationField(readCtx, o, "name"); err == nil && name.Name == "name" && name.Value != "" {
			access.Name = name.Value
			access.BotRole = name.BotRole
		}
	}
	bound, bindErr := f.bindGroupFromName(ctx, o, access.Name)
	next := "unbound"
	if bound {
		next = "bound"
	} else if bindErr != nil {
		next = "unavailable"
	}
	data, _ := json.Marshal(access)
	if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_group_setups SET state=?,access=? WHERE scope=?", next, string(data), scope); err != nil {
		return err
	}
	// Bound groups always get a status panel, including groups bound manually
	// before the first setup pass. The direct group sender needs no @ anchor.
	if bound {
		in, e := f.groupSetupInput(o)
		if e != nil {
			return e
		}
		tx, e := f.db.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		defer tx.Rollback()
		if e = f.queueGroupPanel(ctx, tx, in); e != nil {
			return e
		}
		return tx.Commit()
	}
	return nil
}

func (f *Frontend) GroupInputsOnce(ctx context.Context) error {
	id, in, _, err := f.pending(ctx, "group_input")
	if err != nil || id == "" {
		return err
	}
	if !f.authorized(in.Request) {
		return f.discard(ctx, id)
	}
	var state string
	if err = f.db.QueryRowContext(ctx, "SELECT state FROM hb_feishu_group_setups WHERE scope=?", p.Fingerprint(groupRoot(in.Request.Origin))).Scan(&state); err != nil {
		return err
	}
	if state == "pending" {
		return nil
	}
	route := f.route(in.Request.Origin)
	if route == nil {
		return f.discard(ctx, id)
	}
	applyWorkspaceRoute(&in, *route)
	in.Management = route.Binding == nil && f.planner != nil
	in.UnboundOnboarding = in.Management
	kind := "submit"
	if in.Management {
		kind = "dialogue"
	}
	raw, _ := json.Marshal(in)
	_, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_ingress SET kind=?,data=? WHERE id=? AND kind='group_input' AND done=0", kind, string(raw), id)
	return err
}

func (f *Frontend) groupAccess(ctx context.Context, o p.Origin) p.ConversationAccess {
	var raw string
	var access p.ConversationAccess
	if f.db.QueryRowContext(ctx, "SELECT access FROM hb_feishu_group_setups WHERE scope=?", p.Fingerprint(groupRoot(o))).Scan(&raw) == nil {
		_ = json.Unmarshal([]byte(raw), &access)
	}
	return access
}
