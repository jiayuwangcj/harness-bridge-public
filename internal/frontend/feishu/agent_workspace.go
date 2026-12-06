package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const agentWorkspaceRestriction = "工作区固定在原节点，只能切换到能访问同一工程目录的 Agent；不提供跨节点工程迁移。原 Agent 和工作路径保持不变。"

// projectGroupBound reports whether the group already has a workspace binding
// valid for the base worker or for any configured target. A project-group
// binding is target-independent; validating it only against the base worker's
// workspace list would hide same-worktree targets when the binding uses a
// workspace granted by a target choice.
func (f *Frontend) projectGroupBound(o p.Origin, base Route) bool {
	v, ok := f.workspaceBindings.Load(f.bindingKey(o, base.Target))
	if !ok {
		return false
	}
	binding, ok := v.(p.WorkspaceBinding)
	if !ok {
		return false
	}
	if validBinding(&binding, base.Workspace, base.Workspaces) {
		return true
	}
	for _, choice := range base.Targets {
		if validBinding(&binding, base.Workspace, choice.Workspaces) {
			return true
		}
	}
	return false
}

func (f *Frontend) configuredAgentChoices(o p.Origin) []p.ExecutionChoice {
	base := f.baseRoute(o)
	if base == nil {
		return nil
	}
	choices := append([]p.ExecutionChoice{{ID: "default", Target: base.Target, Workspaces: base.Workspaces}}, base.Targets...)
	if g, ok := f.projectGroup(o); ok && !f.projectGroupBound(o, *base) {
		// A new group starts on the bot's selected worker. Cross-worker access
		// is offered only after an exact worktree proves it is the same host.
		node := base.Target.Node
		for _, choice := range choices {
			if choice.ID == g.Choice {
				node = choice.Target.Node
			}
		}
		filtered := choices[:0]
		for _, choice := range choices {
			if choice.Target.Node == node {
				filtered = append(filtered, choice)
			}
		}
		choices = filtered
	}
	return choices
}

func (f *Frontend) agentWorkspaceInfo(ctx context.Context, id string, in Inbound) (workspaceInfo, error) {
	raw, err := f.agentOperation(ctx, id, in, "workspaces", map[string]any{})
	var info workspaceInfo
	if err != nil {
		return info, err
	}
	if json.Unmarshal(raw, &info) != nil || info.Workspace != in.Request.Workspace || !filepath.IsAbs(info.Path) || filepath.Clean(info.Path) != info.Path {
		return info, p.ErrUnavailable
	}
	return info, nil
}

// Resource names the operator-configured physical worktree. Separate workers
// on the same host may share it; equal directory strings on two hosts do not
// prove access to the same files. Old nodes without resource metadata only
// permit switches within the very same node.
func sameAgentWorkspace(source, destination workspaceInfo, from, to p.Target) bool {
	return source.Workspace == destination.Workspace && source.Path == destination.Path &&
		(from.Node == to.Node || source.Resource != "" && source.Resource == destination.Resource)
}

// Resolve the next harness without adopting its previously selected project.
// Initial selection before a workspace is bound remains independent of this
// rule; it cannot migrate or execute an existing project.
func (f *Frontend) agentDestination(in Inbound, choice p.ExecutionChoice) (Inbound, error) {
	route := f.executionRoute(in.Request.Origin, choice.Target)
	if route == nil {
		return Inbound{}, p.ErrForbidden
	}
	dest := in
	applyWorkspaceRoute(&dest, *route)
	if in.Request.WorkspacePath == "" {
		return dest, nil
	}
	binding := &p.WorkspaceBinding{Workspace: in.Request.Workspace, Path: in.Request.WorkspacePath}
	if !validBinding(binding, route.Workspace, route.Workspaces) {
		return Inbound{}, p.ErrForbidden
	}
	dest.Request.Workspace = binding.Workspace
	dest.Request.WorkspacePath = binding.Path
	dest.Request.Context = nil
	if binding.Workspace != route.Workspace {
		dest.Request.Session = p.WorkspaceSession(route.Session, binding.Workspace)
	}
	return dest, nil
}

func (f *Frontend) checkAgentWorkspace(ctx context.Context, id string, source, dest Inbound) error {
	if source.Request.WorkspacePath == "" || source.Request.Workspace != dest.Request.Workspace || source.Request.WorkspacePath != dest.Request.WorkspacePath {
		return p.ErrForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	from, err := f.agentWorkspaceInfo(ctx, p.Key(id, "source-workspace"), source)
	if err != nil {
		return err
	}
	to, err := f.agentWorkspaceInfo(ctx, p.Key(id, "destination-workspace"), dest)
	if err != nil {
		return err
	}
	if from.Path != source.Request.WorkspacePath || !sameAgentWorkspace(from, to, source.Request.Target, dest.Request.Target) {
		return p.ErrForbidden
	}
	return nil
}

// The human list and management model use the same bounded, read-only filter.
// Unreachable candidates are omitted, never advertised using guessed topology.
func (f *Frontend) availableAgentChoices(ctx context.Context, id string, in Inbound) []p.ExecutionChoice {
	choices := f.configuredAgentChoices(in.Request.Origin)
	if in.Request.WorkspacePath == "" {
		return choices
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	source, err := f.agentWorkspaceInfo(ctx, p.Key(id, "source-workspace"), in)
	allowed := make([]bool, len(choices))
	var workers sync.WaitGroup
	limit := make(chan struct{}, 4)
	for i, choice := range choices {
		if choice.Target == in.Request.Target {
			allowed[i] = true // Current selection stays visible during outages.
			continue
		}
		if err != nil || source.Path != in.Request.WorkspacePath {
			continue
		}
		dest, e := f.agentDestination(in, choice)
		if e != nil {
			continue
		}
		workers.Go(func() {
			select {
			case limit <- struct{}{}:
				defer func() { <-limit }()
			case <-ctx.Done():
				return
			}
			to, e := f.agentWorkspaceInfo(ctx, p.Key(id, "candidate", choice.ID), dest)
			allowed[i] = e == nil && sameAgentWorkspace(source, to, in.Request.Target, dest.Request.Target)
		})
	}
	workers.Wait()
	var result []p.ExecutionChoice
	for i, choice := range choices {
		if allowed[i] {
			result = append(result, choice)
		}
	}
	return result
}
