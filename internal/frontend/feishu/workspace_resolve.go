package feishu

import (
	"context"
	"encoding/json"
	"errors"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (f *Frontend) resolveWorkspaceOption(ctx context.Context, id string, in Inbound, arg string, options []workspaceInfo) (*workspaceInfo, error) {
	// Keep the identities and native sessions of explicitly configured projects.
	if selected := groupWorkspaceMatch(arg, options); selected != nil {
		return selected, nil
	}
	route := f.executionRoute(in.Request.Origin, in.Request.Target)
	if route == nil {
		return nil, p.ErrForbidden
	}
	var selected *workspaceInfo
	for _, root := range options {
		if !root.Recursive {
			continue
		}
		current := in
		current.Request.Workspace, current.Request.WorkspacePath = root.Workspace, ""
		current.Request.Session = route.Session
		if root.Workspace != route.Workspace {
			current.Request.Session = p.WorkspaceSession(route.Session, root.Workspace)
		}
		raw, err := f.agentOperation(ctx, p.Key(id, root.Workspace, arg), current, "workspaces", map[string]string{"resolve": arg})
		if errors.Is(err, p.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var v workspaceInfo
		if json.Unmarshal(raw, &v) != nil || !p.WithinWorkspace(root.Path, v.Path) || v.Workspace != p.ChildWorkspace(root.Workspace, v.Path) || v.Resource != root.Resource {
			return nil, p.ErrUnavailable
		}
		if selected != nil && selected.Path != v.Path {
			return nil, p.ErrConflict
		}
		selected = &v
	}
	return selected, nil
}
