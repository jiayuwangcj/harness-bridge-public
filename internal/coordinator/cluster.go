package coordinator

import (
	"context"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (s *Service) InspectCluster(ctx context.Context, who p.Principal, op p.ClusterOperation) (p.ClusterSnapshot, error) {
	empty := p.ClusterSnapshot{}
	if op.Version != p.ClusterVersion || op.ID == "" || len(op.ID) > 256 || op.Origin.Validate() != nil {
		return empty, p.ErrInvalid
	}
	allowed := false
	for _, origin := range s.ClusterReadOrigins {
		allowed = allowed || origin == op.Origin
	}
	if !allowed {
		return empty, p.ErrForbidden
	}
	switch who.Role {
	case "frontend":
		if who.ID != op.Origin.Frontend || op.Parent != "" || op.Attempt != "" {
			return empty, p.ErrForbidden
		}
	case "node":
		if op.Parent == "" || op.Attempt == "" {
			return empty, p.ErrForbidden
		}
		task, err := s.Store.Get(ctx, op.Parent)
		if err != nil {
			return empty, p.ErrForbidden
		}
		active := task.State == p.Dispatching || task.State == p.Accepted || task.State == p.Running
		if task.Request.Origin != op.Origin || task.Request.Target.Node != who.ID || task.Attempt != op.Attempt || task.Request.Parent != "" || !active {
			return empty, p.ErrForbidden
		}
	default:
		return empty, p.ErrForbidden
	}
	if !s.ClusterEnabled {
		return empty, p.ErrUnsupported
	}
	reader, ok := s.Store.(port.ClusterSnapshotReader)
	if !ok {
		return empty, p.ErrUnsupported
	}
	return reader.ClusterSnapshot(ctx)
}
