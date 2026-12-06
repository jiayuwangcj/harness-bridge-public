package feishu

import (
	"context"

	"github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

// NewWithGroupOperations exposes scoped tools over an existing authenticated
// host gateway. It creates neither a listener nor per-bot credentials on nodes.
func NewWithGroupOperations(raw []byte, factories registry.DialogueFactories, register port.ConversationRegistrar, bind func(port.ConversationGroups) func()) (port.Frontend, error) {
	f, err := NewWithConversations(raw, factories, register)
	if err == nil {
		f.(*runner).groupOperationBinder = bind
	}
	return f, err
}

func (f *Frontend) nativeGroups() *groupops.Service {
	s := &groupops.Service{DB: f.db, Parents: f.client, Fields: f.groupFields, Active: &f.groupActive, Authorize: func(o p.Origin) bool { return f.baseRoute(o) != nil }}
	if creator, ok := f.groupFields.(port.ConversationCreator); ok {
		s.Creator = creator
	}
	if f.config.ProjectGroups && f.conversationRegistrar != nil {
		s.Register = func(ctx context.Context, o p.Origin) error { return f.registerCreatedProjectGroup(ctx, o) }
	}
	return s
}
