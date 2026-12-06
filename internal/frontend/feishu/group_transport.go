package feishu

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	docx "github.com/larksuite/oapi-sdk-go/v3/service/docx/v1"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const announcementHeading = "工程信息\n"

type groupFields struct {
	api *lark.Client
	bot string
}

func groupRole(d *im.GetChatRespData, app, bot string) string {
	if d == nil {
		return "unknown"
	}
	if bot != "" && dereference(d.OwnerId) == bot {
		return "owner"
	}
	for _, id := range d.BotManagerIdList {
		if id == app {
			return "administrator"
		}
	}
	if d.OwnerId == nil || *d.OwnerId == "" {
		return "unknown"
	}
	return "member"
}

func (g groupFields) ReadConversationAccess(ctx context.Context, o p.Origin) (p.ConversationAccess, error) {
	access := p.ConversationAccess{BotRole: "unknown"}
	if o.Kind != "group" || o.Validate() != nil {
		return access, p.ErrForbidden
	}
	r, err := g.api.Im.Chat.Get(ctx, im.NewGetChatReqBuilder().ChatId(o.Chat).UserIdType("open_id").Build())
	if err != nil || r == nil {
		return access, p.ErrUnavailable
	}
	if !r.Success() || r.Data == nil {
		return access, groupAPIError(r.Code)
	}
	access.BotRole = groupRole(r.Data, o.App, g.bot)
	access.Name = dereference(r.Data.Name)
	scopes, err := g.api.Application.Scope.List(ctx)
	if err != nil || scopes == nil || !scopes.Success() || scopes.Data == nil || scopes.Data.Scopes == nil {
		return access, p.ErrUnavailable
	}
	access.ReadAllKnown = true
	for _, scope := range scopes.Data.Scopes {
		if scope != nil && scope.ScopeName != nil && scope.GrantStatus != nil && *scope.GrantStatus == 1 && *scope.ScopeName == "im:message.group_msg" {
			access.ReadAll = true
		}
	}
	return access, nil
}

func groupPanelLookup(api *lark.Client, app, bot string) GroupPanelLookup {
	return func(ctx context.Context, o p.Origin, reference string) error {
		if o.Kind != "group" || o.Chat == "" {
			return p.ErrForbidden
		}
		r, err := api.Im.Message.Get(ctx, im.NewGetMessageReqBuilder().MessageId(reference).Build())
		if err != nil || r == nil || !r.Success() || r.Data == nil || len(r.Data.Items) != 1 {
			return p.ErrUnavailable
		}
		m := r.Data.Items[0]
		if m == nil || dereference(m.MessageId) != reference || dereference(m.ChatId) != o.Chat || m.Sender == nil || dereference(m.Sender.SenderType) != "app" || m.Deleted != nil && *m.Deleted {
			return p.ErrForbidden
		}
		own := dereference(m.Sender.OpenBotId) == bot || dereference(m.Sender.IdType) == "app_id" && dereference(m.Sender.Id) == app || dereference(m.Sender.IdType) == "open_id" && dereference(m.Sender.Id) == bot
		if !own || (dereference(m.MsgType) != "interactive" && dereference(m.MsgType) != "card") {
			return p.ErrForbidden
		}
		return nil
	}
}

type groupWriteKey struct{}
type groupRoundTripper struct{ base http.RoundTripper }

func (t groupRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if count, ok := r.Context().Value(groupWriteKey{}).(*atomic.Int32); ok && r.Method != http.MethodGet && (r.URL.Path == "/open-apis/im/v1/chats" || strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/chats/") || strings.HasPrefix(r.URL.Path, "/open-apis/docx/v1/chats/")) {
		if count.Add(1) > 1 {
			return nil, p.ErrUnavailable
		}
		r = r.Clone(r.Context())
		r.GetBody = nil
	}
	return t.base.RoundTrip(r)
}

func (g groupFields) CreateConversation(ctx context.Context, o p.Origin, operation, name string) (p.Origin, error) {
	if o.Validate() != nil || !p.ValidDelegationID(operation) || !p.ValidGroupValue("name", name) {
		return p.Origin{}, p.ErrInvalid
	}
	ctx = context.WithValue(ctx, groupWriteKey{}, new(atomic.Int32))
	body := im.NewCreateChatReqBodyBuilder().Name(name).OwnerId(o.Actor).UserIdList([]string{o.Actor}).ChatMode("group").ChatType("private").Build()
	r, err := g.api.Im.Chat.Create(ctx, im.NewCreateChatReqBuilder().UserIdType("open_id").SetBotManager(true).Uuid(operation[:32]).Body(body).Build())
	if err != nil || r == nil {
		return p.Origin{}, p.ErrUnavailable
	}
	if !r.Success() {
		return p.Origin{}, groupAPIError(r.Code)
	}
	if r.Data == nil || dereference(r.Data.ChatId) == "" {
		return p.Origin{}, p.ErrUnavailable
	}
	o.Kind, o.Chat, o.Thread = "group", *r.Data.ChatId, ""
	return o, nil
}

func (g groupFields) ReadConversationField(ctx context.Context, o p.Origin, field string) (p.ConversationField, error) {
	value := p.ConversationField{Name: field}
	if o.Kind != "group" || o.Chat == "" {
		return value, p.ErrForbidden
	}
	if field == "name" || field == "description" {
		r, err := g.api.Im.Chat.Get(ctx, im.NewGetChatReqBuilder().ChatId(o.Chat).Build())
		if err != nil || r == nil {
			return value, p.ErrUnavailable
		}
		if !r.Success() || r.Data == nil {
			return value, groupAPIError(r.Code)
		}
		if field == "name" {
			value.Value = dereference(r.Data.Name)
		} else {
			value.Value = dereference(r.Data.Description)
		}
		value.BotRole = groupRole(r.Data, o.App, g.bot)
		return value, nil
	}
	if field != "announcement" {
		return value, p.ErrUnsupported
	}
	meta, err := g.api.Docx.ChatAnnouncement.Get(ctx, docx.NewGetChatAnnouncementReqBuilder().ChatId(o.Chat).Build())
	if err != nil || meta == nil {
		return value, p.ErrUnavailable
	}
	if !meta.Success() || meta.Data == nil {
		return value, groupAPIError(meta.Code)
	}
	if meta.Data.RevisionId == nil {
		return value, p.ErrUnavailable
	}
	if meta.Data.AnnouncementType == nil || *meta.Data.AnnouncementType != "docx" {
		return value, p.ErrUnsupported
	}
	value.Revision = *meta.Data.RevisionId
	page := ""
	for pages := 0; pages < 20; pages++ {
		r, err := g.api.Docx.ChatAnnouncementBlockChildren.Get(ctx, docx.NewGetChatAnnouncementBlockChildrenReqBuilder().ChatId(o.Chat).BlockId(o.Chat).PageSize(200).PageToken(page).Build())
		if err != nil || r == nil {
			return value, p.ErrUnavailable
		}
		if !r.Success() || r.Data == nil {
			return value, groupAPIError(r.Code)
		}
		if r.Data.HasMore == nil || r.Data.Items == nil {
			return value, p.ErrUnavailable
		}
		for _, block := range r.Data.Items {
			if block == nil || block.Text == nil {
				continue
			}
			var text strings.Builder
			for _, element := range block.Text.Elements {
				if element != nil && element.TextRun != nil {
					text.WriteString(dereference(element.TextRun.Content))
				}
			}
			if strings.HasPrefix(text.String(), announcementHeading) {
				if value.Reference != "" || dereference(block.BlockId) == "" {
					return value, p.ErrConflict
				}
				value.Reference, value.Value = *block.BlockId, strings.TrimPrefix(text.String(), announcementHeading)
			}
		}
		if r.Data.HasMore == nil || !*r.Data.HasMore {
			return value, nil
		}
		if dereference(r.Data.PageToken) == "" || *r.Data.PageToken == page {
			return value, p.ErrUnavailable
		}
		page = *r.Data.PageToken
	}
	return value, p.ErrUnavailable
}

func (g groupFields) WriteConversationField(ctx context.Context, o p.Origin, change p.ConversationChange, previous p.ConversationField) (p.ConversationField, error) {
	result := p.ConversationField{Name: change.Field, Value: change.Value, Reference: previous.Reference}
	if o.Kind != "group" || o.Chat == "" || change.ID == "" || previous.Name != change.Field {
		return result, p.ErrForbidden
	}
	// Reuse the one-write SDK transport guard. It suppresses internal retries
	// after an ambiguous write so only the explicit read recovery can proceed.
	ctx = context.WithValue(ctx, groupWriteKey{}, new(atomic.Int32))
	if change.Field == "name" || change.Field == "description" {
		body := im.NewUpdateChatReqBodyBuilder()
		if change.Field == "name" {
			body.Name(change.Value)
		} else {
			body.Description(change.Value)
		}
		r, err := g.api.Im.Chat.Update(ctx, im.NewUpdateChatReqBuilder().ChatId(o.Chat).Body(body.Build()).Build())
		if err != nil || r == nil {
			return result, p.ErrUnavailable
		}
		if !r.Success() {
			return result, groupAPIError(r.Code)
		}
		return result, nil
	}
	if change.Field != "announcement" {
		return result, p.ErrUnsupported
	}
	elements := []*docx.TextElement{docx.NewTextElementBuilder().TextRun(docx.NewTextRunBuilder().Content(announcementHeading + change.Value).Build()).Build()}
	if previous.Reference != "" {
		update := docx.NewUpdateBlockRequestBuilder().BlockId(previous.Reference).UpdateTextElements(docx.NewUpdateTextElementsRequestBuilder().Elements(elements).Build()).Build()
		r, err := g.api.Docx.ChatAnnouncementBlock.BatchUpdate(ctx, docx.NewBatchUpdateChatAnnouncementBlockReqBuilder().ChatId(o.Chat).RevisionId(previous.Revision).ClientToken(change.ID).Body(docx.NewBatchUpdateChatAnnouncementBlockReqBodyBuilder().Requests([]*docx.UpdateBlockRequest{update}).Build()).Build())
		if err != nil || r == nil {
			return result, p.ErrUnavailable
		}
		if !r.Success() {
			return result, groupAPIError(r.Code)
		}
		return result, nil
	}
	block := docx.NewBlockBuilder().BlockType(2).Text(docx.NewTextBuilder().Elements(elements).Build()).Build()
	r, err := g.api.Docx.ChatAnnouncementBlockChildren.Create(ctx, docx.NewCreateChatAnnouncementBlockChildrenReqBuilder().ChatId(o.Chat).BlockId(o.Chat).RevisionId(previous.Revision).ClientToken(change.ID).Body(docx.NewCreateChatAnnouncementBlockChildrenReqBodyBuilder().Children([]*docx.Block{block}).Index(-1).Build()).Build())
	if err != nil || r == nil {
		return result, p.ErrUnavailable
	}
	if !r.Success() {
		return result, groupAPIError(r.Code)
	}
	if r.Data == nil || len(r.Data.Children) != 1 || r.Data.Children[0] == nil || dereference(r.Data.Children[0].BlockId) == "" {
		return result, p.ErrUnavailable
	}
	result.Reference = *r.Data.Children[0].BlockId
	return result, nil
}

func dereference(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func groupAPIError(code int) error {
	// Stable error codes only. A rejection does not expose the platform body.
	if code == 99991672 || code == 99991668 || code == 230002 || code == 232002 {
		return p.ErrForbidden
	}
	return p.ErrUnavailable
}
