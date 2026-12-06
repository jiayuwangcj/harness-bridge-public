package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// PeerTransport sends one admitted handoff. It must not retry an ambiguous send.
// The host chooses identity/recipient and the original task chooses its scope.
type PeerTransport interface {
	Send(context.Context, p.Delegation) (p.DelegationReceipt, error)
}

type AgentDelegator interface {
	SubmitDelegation(context.Context, p.DelegationRequest) (p.DelegationStatus, error)
	DelegationStatus(context.Context, string) (p.DelegationStatus, error)
	CancelDelegation(context.Context, string) (p.DelegationStatus, error)
}
type DelegationRecoverer interface {
	RecoverDelegation(context.Context, p.DelegationRecovery) (p.DelegationStatus, error)
}
