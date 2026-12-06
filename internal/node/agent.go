package node

import (
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
)

func (e *Executor) Manage(ctx context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	if op.Target.Node != e.Node.ID {
		return p.AgentResponse{}, p.ErrForbidden
	}
	w, err := e.resolveWorkspace(op.Workspace, op.WorkspacePath)
	if err != nil {
		return p.AgentResponse{}, p.ErrForbidden
	}
	provider, err := e.Providers.Resolve(op.Target)
	if err != nil {
		return p.AgentResponse{}, err
	}
	if op.Action == "workspaces" {
		var args struct {
			Resolve string `json:"resolve"`
		}
		if len(op.Arguments) > 0 && json.Unmarshal(op.Arguments, &args) != nil {
			return p.AgentResponse{}, p.ErrInvalid
		}
		if args.Resolve != "" {
			w, err = e.resolveWorkspaceArgument(ctx, w, args.Resolve)
			if err != nil {
				return p.AgentResponse{}, err
			}
		}
		raw, _ := json.Marshal(map[string]any{"workspace": w.ID, "path": w.Path, "resource": w.Resource, "recursive": w.Recursive})
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	if op.Action == "reconcile" {
		return e.reconcileTask(ctx, op)
	}
	if op.Action == "artifacts_info" {
		if e.Artifacts == nil {
			return p.AgentResponse{}, p.ErrUnsupported
		}
		raw, _ := json.Marshal(map[string]any{"version": p.ArtifactVersion, "read": true, "max_bytes": p.MaxArtifactBytes, "max_items": p.MaxArtifacts, "page_bytes": p.ArtifactChunkBytes})
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	if op.Action == "artifacts" || op.Action == "artifact_read" {
		return e.artifactOperation(ctx, op)
	}
	if op.Action == "context" || op.Action == "context_import" || op.Action == "context_info" {
		return e.contextOperation(ctx, op, w, provider)
	}
	manager, ok := provider.(port.AgentManager)
	if !ok {
		return p.AgentResponse{}, p.ErrUnsupported
	}
	return manager.Manage(ctx, op, w.Path)
}
func (e *Executor) CloseProviders() {
	for _, d := range e.Providers.Descriptors() {
		for _, c := range d.Capabilities {
			v, err := e.Providers.Resolve(p.Target{Provider: d.ID, Capability: c.ID})
			if err == nil {
				if closer, ok := v.(io.Closer); ok {
					_ = closer.Close()
				}
			}
			break
		}
	}
}
