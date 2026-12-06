package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/conversation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type CardConfig struct {
	Listen            string `json:"listen"`
	TokenFile         string `json:"token_file"`
	AllowInsecureHTTP bool   `json:"allow_insecure_http,omitempty"`
	TLSCertFile       string `json:"tls_cert_file,omitempty"`
	TLSKeyFile        string `json:"tls_key_file,omitempty"`
}

func (c CardConfig) validate() error {
	host, _, e := net.SplitHostPort(c.Listen)
	ip := net.ParseIP(host)
	if e != nil || c.TokenFile == "" || (c.TLSCertFile == "") != (c.TLSKeyFile == "") || c.TLSKeyFile == "" && !c.AllowInsecureHTTP && !(ip != nil && ip.IsLoopback()) {
		return p.ErrInvalid
	}
	return nil
}
func (f *Frontend) serveCards(ctx context.Context, cancel context.CancelFunc, c CardConfig, sender port.CardTransport) (func(), error) {
	if c.validate() != nil {
		return nil, p.ErrInvalid
	}
	var origins []p.Origin
	for _, r := range f.config.Routes {
		origins = append(origins, r.Origin)
	}
	s, e := conversation.Open(ctx, f.db, origins, f.client, sender)
	if e != nil {
		return nil, e
	}
	token, e := privatefile.Read(c.TokenFile)
	if e != nil {
		return nil, p.ErrForbidden
	}
	h, e := conversation.Handler(s, strings.TrimSpace(string(token)))
	if e != nil {
		return nil, e
	}
	groups, e := groupops.Handler(f.nativeGroups(), strings.TrimSpace(string(token)))
	if e != nil {
		return nil, e
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/conversation/groups", groups)
	mux.Handle("/", h)
	return serveGateway(ctx, cancel, CollaborationConfig{Listen: c.Listen, TokenFile: c.TokenFile, AllowInsecureHTTP: c.AllowInsecureHTTP, TLSCertFile: c.TLSCertFile, TLSKeyFile: c.TLSKeyFile}, mux)
}

type sdkPatch func(context.Context, *im.PatchMessageReq, ...larkcore.RequestOptionFunc) (*im.PatchMessageResp, error)
type cardSender struct {
	send   sdkReply
	patch  sdkPatch
	render func(p.CardContent) (string, error)
}

func compactActions(actions []any) map[string]any {
	return map[string]any{"tag": "action", "layout": "flow", "actions": actions}
}

func renderToolCard(c p.CardContent) (string, error) {
	if c.Validate() != nil {
		return "", p.ErrInvalid
	}
	var card map[string]any
	if json.Unmarshal([]byte(renderCard(c.Text, 2)), &card) != nil {
		return "", p.ErrInvalid
	}
	card["config"] = map[string]bool{"wide_screen_mode": true, "update_multi": true}
	if len(c.Buttons) > 0 {
		var buttons []any
		for _, b := range c.Buttons {
			buttons = append(buttons, map[string]any{"tag": "button", "text": map[string]string{"tag": "plain_text", "content": b.Text}, "type": "default", "url": b.URL})
		}
		card["elements"] = append(card["elements"].([]any), compactActions(buttons))
	}
	title := c.Title
	if title == "" {
		title = "处理结果"
	}
	applyPanel(card, sourceModel, title)
	raw, e := json.Marshal(card)
	if e != nil || len(raw) > 28<<10 {
		return "", p.ErrInvalid
	}
	return string(raw), nil
}
func (s cardSender) Apply(ctx context.Context, o p.CardOperation, t p.Task, message string) (string, error) {
	if o.Validate() != nil || o.Card == nil || t.Request.Origin != o.Origin || t.Request.RequestID == "" {
		return "", &port.CardRejected{Code: "invalid_card_target"}
	}
	render := s.render
	if render == nil {
		render = renderToolCard
	}
	content, e := render(*o.Card)
	if e != nil {
		return "", &port.CardRejected{Code: "invalid_card_content"}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, peerSendKey{}, new(atomic.Int32))
	switch o.Action {
	case "send":
		body := im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(content).Uuid(o.ID[:32]).ReplyInThread(o.Origin.Thread != "").Build()
		resp, e := s.send(ctx, im.NewReplyMessageReqBuilder().MessageId(t.Request.RequestID).Body(body).Build())
		if e != nil {
			return "", p.ErrUnavailable
		}
		if resp != nil && !resp.Success() {
			return "", &port.CardRejected{Code: fmt.Sprintf("feishu_api_%d", resp.Code)}
		}
		if resp == nil || resp.Data == nil || value(resp.Data.MessageId) == "" {
			return "", p.ErrUnavailable
		}
		return value(resp.Data.MessageId), nil
	case "update":
		if message == "" {
			return "", &port.CardRejected{Code: "missing_owned_card"}
		}
		resp, e := s.patch(ctx, im.NewPatchMessageReqBuilder().MessageId(message).Body(im.NewPatchMessageReqBodyBuilder().Content(content).Build()).Build())
		if e != nil {
			return "", p.ErrUnavailable
		}
		if resp != nil && !resp.Success() {
			return "", &port.CardRejected{Code: fmt.Sprintf("feishu_api_%d", resp.Code)}
		}
		if resp == nil {
			return "", p.ErrUnavailable
		}
		return message, nil
	default:
		return "", &port.CardRejected{Code: "unsupported_card_action"}
	}
}
