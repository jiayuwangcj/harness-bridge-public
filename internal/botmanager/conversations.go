package botmanager

import (
	"context"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func validBotConversation(bot port.ManagedBot, origin p.Origin) bool {
	if bot.Origin == nil || origin.Validate() != nil || origin.Kind != "group" || origin.Thread != "" {
		return false
	}
	expected := *bot.Origin
	expected.Kind, expected.Chat, expected.Thread = "group", origin.Chat, ""
	return origin == expected
}

func (s *Service) registerConversation(ctx context.Context, id string, origin p.Origin) error {
	if ctx.Err() != nil {
		return p.ErrUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.journal.Records[id]
	if s.lock == nil || r == nil || r.State != "configured" || !validBotConversation(r.Bot, origin) {
		return p.ErrForbidden
	}
	owner, ok := s.owner(r.Bot.Owner)
	if !ok || !owner.ProjectGroups || owner.Target != r.Bot.Target || owner.Workspace != r.Bot.Workspace {
		return p.ErrForbidden
	}
	for _, existing := range r.Bot.Conversations {
		if existing == origin {
			// Repair a lost access projection without repeating enrollment.
			return s.exportAccess()
		}
	}
	if len(r.Bot.Conversations) >= 64 {
		return p.ErrConflict
	}
	r.Bot.Conversations = append(r.Bot.Conversations, origin)
	if err := s.save(); err != nil {
		r.Bot.Conversations = r.Bot.Conversations[:len(r.Bot.Conversations)-1]
		return err
	}
	return s.exportAccess()
}
