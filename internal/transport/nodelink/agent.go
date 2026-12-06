package nodelink

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"time"
)

func (h *Hub) Manage(ctx context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	h.mu.Lock()
	active := h.connections[op.Target.Node]
	if active == nil {
		h.mu.Unlock()
		return p.AgentResponse{}, p.ErrUnavailable
	}
	allowed := false
	for _, provider := range active.node.Providers {
		if provider.ID == op.Target.Provider && (provider.Management == p.AgentVersion || (op.Action == "workspaces" || op.Action == "reconcile" || op.Action == "artifacts_info" || op.Action == "artifacts" || op.Action == "artifact_read") && active.node.Management == p.AgentVersion) {
			for _, cap := range provider.Capabilities {
				allowed = allowed || cap.ID == op.Target.Capability
			}
		}
	}
	if !allowed {
		h.mu.Unlock()
		return p.AgentResponse{}, p.ErrUnsupported
	}
	if len(active.pending) >= 64 {
		h.mu.Unlock()
		return p.AgentResponse{}, p.ErrUnavailable
	}
	id := p.ID()
	ch := make(chan frame, 1)
	active.pending[id] = ch
	h.mu.Unlock()
	defer func() { h.mu.Lock(); delete(active.pending, id); h.mu.Unlock() }()
	if send(ctx, active.conn, frame{Type: "agent_request", Epoch: active.epoch, QueryID: id, Agent: &op}) != nil {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case <-active.done:
		return p.AgentResponse{}, p.ErrUnavailable
	case <-ctx.Done():
		return p.AgentResponse{}, p.ErrUnavailable
	case <-timer.C:
		return p.AgentResponse{}, p.ErrUnavailable
	case f := <-ch:
		for _, e := range []error{p.ErrInvalid, p.ErrForbidden, p.ErrConflict, p.ErrNotFound, p.ErrUnsupported, p.ErrUnavailable} {
			if f.ErrorCode == e.Error() {
				return p.AgentResponse{}, e
			}
		}
		if f.ErrorCode != "" || f.AgentResult == nil || f.AgentResult.Version != p.AgentVersion {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return *f.AgentResult, nil
	}
}
