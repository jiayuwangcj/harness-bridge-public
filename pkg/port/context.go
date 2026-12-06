package port

import (
	"context"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// ContextExporter reads the current exact-scope native history. It must not
// create/resume an agent, invoke a model or execute/replay historical tools.
type ContextExporter interface {
	ExportContext(context.Context, p.AgentOperation, string) (p.ContextSnapshot, error)
}

// ContextReceiver advertises that a provider passes the host's context intro
// and bound read-only history tool into its native model loop.
type ContextReceiver interface{ SupportsContext() bool }
