package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type ConversationCards interface {
	Operation(context.Context, p.CardOperation) (p.CardStatus, error)
}

// The platform message ID remains private to the frontend journal.
type CardTransport interface {
	Apply(context.Context, p.CardOperation, p.Task, string) (string, error)
}

// CardRejected represents a definite platform rejection, not an ambiguous I/O error.
type CardRejected struct{ Code string }

func (e *CardRejected) Error() string { return e.Code }
