package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// BalanceReader performs a read-only account query using the execution
// provider's credentials. It never starts, resumes or modifies an agent.
type BalanceReader interface {
	ReadBalance(context.Context) p.AccountBalance
}
