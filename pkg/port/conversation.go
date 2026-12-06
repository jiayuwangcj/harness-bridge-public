package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// ConversationFields changes metadata for the host-bound conversation only.
// Read is also the recovery path for an uncertain desired-state write.
type ConversationFields interface {
	ReadConversationField(context.Context, p.Origin, string) (p.ConversationField, error)
	WriteConversationField(context.Context, p.Origin, p.ConversationChange, p.ConversationField) (p.ConversationField, error)
}

type ConversationCreator interface {
	// The creator invites the bound authorized actor and the calling bot only.
	CreateConversation(context.Context, p.Origin, string, string) (p.Origin, error)
}

type ConversationAccessReader interface {
	ReadConversationAccess(context.Context, p.Origin) (p.ConversationAccess, error)
}

type ConversationGroups interface {
	GroupOperation(context.Context, p.GroupOperation) (p.GroupStatus, error)
}
