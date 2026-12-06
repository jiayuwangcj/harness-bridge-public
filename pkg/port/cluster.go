package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// ClusterInspector is independent of execution/session management. Only explicit
// cluster readers may use it; node callers also prove an active root invocation.
type ClusterInspector interface {
	InspectCluster(context.Context, p.ClusterOperation) (p.ClusterSnapshot, error)
}
type ClusterSnapshotReader interface {
	ClusterSnapshot(context.Context) (p.ClusterSnapshot, error)
}
