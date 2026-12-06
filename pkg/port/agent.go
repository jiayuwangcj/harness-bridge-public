package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// AgentManager is optional and orthogonal to queued execution. Configuration
// queries and session operations must not wait behind a long-running turn.
type AgentManager interface {
	Manage(context.Context, p.AgentOperation, string) (p.AgentResponse, error)
}

type AgentTasks interface {
	ListTasks(context.Context, p.Request) ([]p.Task, error)
	SessionBusy(context.Context, p.Request) (bool, error)
}

type AgentTaskPager interface {
	ListTaskPage(context.Context, p.Request, int64, int64) (p.TaskPage, error)
}
