package feishu

import (
	"context"
	"encoding/json"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	cardkit "github.com/larksuite/oapi-sdk-go/v3/service/cardkit/v1"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"net/http"
	"strings"
	"sync/atomic"
)

type previewTransport interface {
	Create(context.Context, string) (string, error)
	Send(context.Context, p.Task, string, string) (string, error)
	Update(context.Context, string, string, int, string) error
	Close(context.Context, string, int, string) error
}

type streamTransport struct {
	create   func(context.Context, *cardkit.CreateCardReq, ...larkcore.RequestOptionFunc) (*cardkit.CreateCardResp, error)
	content  func(context.Context, *cardkit.ContentCardElementReq, ...larkcore.RequestOptionFunc) (*cardkit.ContentCardElementResp, error)
	settings func(context.Context, *cardkit.SettingsCardReq, ...larkcore.RequestOptionFunc) (*cardkit.SettingsCardResp, error)
	send     sdkReply
}

func previewCard(text string) string {
	raw, _ := json.Marshal(map[string]any{
		"schema": "2.0",
		"config": map[string]any{"streaming_mode": true, "update_multi": true, "summary": map[string]string{"content": "正在生成"}},
		"body": map[string]any{"elements": []any{
			map[string]string{"tag": "markdown", "element_id": "body", "content": text},
		}},
	})
	return string(raw)
}

func streamContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, streamWriteKey{}, new(atomic.Int32))
}

func (s streamTransport) Create(ctx context.Context, text string) (string, error) {
	r, err := s.create(streamContext(ctx), cardkit.NewCreateCardReqBuilder().Body(cardkit.NewCreateCardReqBodyBuilder().Type("card_json").Data(previewCard(text)).Build()).Build())
	if err != nil {
		return "", safeChannelError(err)
	}
	if r == nil {
		return "", p.ErrUnavailable
	}
	if !r.Success() {
		return "", safeChannelError(&r.CodeError)
	}
	if r.Data == nil || value(r.Data.CardId) == "" {
		return "", p.ErrUnavailable
	}
	return value(r.Data.CardId), nil
}

func (s streamTransport) Send(ctx context.Context, task p.Task, card, uuid string) (string, error) {
	raw, _ := json.Marshal(map[string]any{"type": "card", "data": map[string]string{"card_id": card}})
	r, err := s.send(context.WithValue(ctx, peerSendKey{}, new(atomic.Int32)), im.NewReplyMessageReqBuilder().MessageId(task.Request.RequestID).Body(im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(string(raw)).Uuid(uuid).ReplyInThread(task.Request.Origin.Thread != "").Build()).Build())
	if err != nil {
		return "", safeChannelError(err)
	}
	if r == nil {
		return "", p.ErrUnavailable
	}
	if !r.Success() {
		return "", safeChannelError(&r.CodeError)
	}
	if r.Data == nil || value(r.Data.MessageId) == "" {
		return "", p.ErrUnavailable
	}
	return value(r.Data.MessageId), nil
}

func (s streamTransport) Update(ctx context.Context, card, text string, seq int, uuid string) error {
	r, err := s.content(streamContext(ctx), cardkit.NewContentCardElementReqBuilder().CardId(card).ElementId("body").Body(cardkit.NewContentCardElementReqBodyBuilder().Content(text).Sequence(seq).Uuid(uuid).Build()).Build())
	if err != nil {
		return safeChannelError(err)
	}
	if r == nil {
		return p.ErrUnavailable
	}
	if !r.Success() {
		return safeChannelError(&r.CodeError)
	}
	return nil
}

func (s streamTransport) Close(ctx context.Context, card string, seq int, uuid string) error {
	r, err := s.settings(streamContext(ctx), cardkit.NewSettingsCardReqBuilder().CardId(card).Body(cardkit.NewSettingsCardReqBodyBuilder().Settings(`{"config":{"streaming_mode":false,"summary":{"content":"实时进展"}}}`).Sequence(seq).Uuid(uuid).Build()).Build())
	if err != nil {
		return safeChannelError(err)
	}
	if r == nil {
		return p.ErrUnavailable
	}
	if !r.Success() {
		return safeChannelError(&r.CodeError)
	}
	return nil
}

type streamWriteKey struct{}
type streamRoundTripper struct{ base http.RoundTripper }

func (t streamRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if count, ok := r.Context().Value(streamWriteKey{}).(*atomic.Int32); ok && strings.HasPrefix(r.URL.Path, "/open-apis/cardkit/") {
		if count.Add(1) > 1 {
			return nil, p.ErrUnavailable
		}
		r = r.Clone(r.Context())
		r.GetBody = nil
	}
	return (peerRoundTripper{base: t.base}).RoundTrip(r)
}
