package feishu

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/delegation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type CollaborationConfig struct {
	Listen            string `json:"listen"`
	TokenFile         string `json:"token_file"`
	AllowInsecureHTTP bool   `json:"allow_insecure_http,omitempty"`
	TLSCertFile       string `json:"tls_cert_file,omitempty"`
	TLSKeyFile        string `json:"tls_key_file,omitempty"`
	delegation.Config
}

func (c CollaborationConfig) validate(front Config) error {
	if c.Config.Validate() != nil || c.TokenFile == "" || (c.TLSCertFile == "") != (c.TLSKeyFile == "") {
		return p.ErrInvalid
	}
	host, _, err := net.SplitHostPort(c.Listen)
	if err != nil {
		return p.ErrInvalid
	}
	ip := net.ParseIP(host)
	if c.TLSKeyFile == "" && !c.AllowInsecureHTTP && !(ip != nil && ip.IsLoopback()) {
		return p.ErrInvalid
	}
	for _, peer := range c.Peers {
		if peer.Subject.Namespace != p.Key("feishu", front.AppID) || peer.Subject.ID == front.BotOpenID {
			return p.ErrInvalid
		}
		for _, o := range peer.Origins {
			// v1 requires an explicitly configured thread. Never export private
			// requests to a group or infer a new audience from a model argument.
			if o.Kind != "group" || o.Thread == "" || o.Frontend != front.ID || o.Platform != "feishu" || o.App != front.AppID {
				return p.ErrInvalid
			}
			found := false
			for _, route := range front.Routes {
				found = found || route.Origin == o
			}
			if !found {
				return p.ErrInvalid
			}
		}
	}
	return nil
}
func (f *Frontend) enableCollaboration(ctx context.Context, c CollaborationConfig, sender port.PeerTransport) error {
	if c.validate(f.config) != nil {
		return p.ErrInvalid
	}
	transports := map[string]port.PeerTransport{}
	for _, peer := range c.Peers {
		transports[peer.ID] = sender
	}
	service, err := delegation.Open(ctx, f.db, c.Config, f.client, transports)
	if err != nil {
		return err
	}
	f.delegations = service
	return nil
}
func (f *Frontend) serveCollaboration(ctx context.Context, cancel context.CancelFunc, c CollaborationConfig) (func(), error) {
	token, err := privatefile.Read(c.TokenFile)
	if err != nil {
		return nil, p.ErrForbidden
	}
	handler, err := delegation.Handler(f.delegations, strings.TrimSpace(string(token)))
	if err != nil {
		return nil, err
	}
	return serveGateway(ctx, cancel, c, handler)
}

func serveGateway(ctx context.Context, cancel context.CancelFunc, c CollaborationConfig, handler http.Handler) (func(), error) {
	var tlsConfig *tls.Config
	if c.TLSKeyFile != "" {
		cert, err := privatefile.Read(c.TLSCertFile)
		if err != nil {
			return nil, p.ErrForbidden
		}
		key, err := privatefile.Read(c.TLSKeyFile)
		if err != nil {
			return nil, p.ErrForbidden
		}
		pair, err := tls.X509KeyPair(cert, key)
		if err != nil {
			return nil, p.ErrInvalid
		}
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return nil, p.ErrUnavailable
	}
	if tlsConfig != nil {
		listener = tls.NewListener(listener, tlsConfig)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 25 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8192, ErrorLog: log.New(io.Discard, "", 0)}
	server.BaseContext = func(net.Listener) context.Context { return ctx }
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener); cancel() }()
	return func() {
		wait, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer stop()
		if server.Shutdown(wait) != nil {
			_ = server.Close()
		}
		<-done
	}, nil
}

type peerSender struct{ send sdkReply }

type peerSendKey struct{}
type peerRoundTripper struct{ base http.RoundTripper }

func (t peerRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if count, ok := r.Context().Value(peerSendKey{}).(*atomic.Int32); ok && (r.Method == http.MethodPost && (strings.HasSuffix(r.URL.Path, "/reply") || r.URL.Path == "/open-apis/im/v1/messages") || r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/messages/")) {
		// The pinned SDK retries token errors and dial failures internally. A
		// handoff cannot let that policy resubmit an uncertain external task.
		if count.Add(1) > 1 {
			return nil, p.ErrUnavailable
		}
		r = r.Clone(r.Context())
		r.GetBody = nil
	}
	return t.base.RoundTrip(r)
}

func (s peerSender) Send(ctx context.Context, d p.Delegation) (p.DelegationReceipt, error) {
	var receipt p.DelegationReceipt
	if d.Request.Origin.Kind != "group" || d.Request.Origin.Thread == "" || d.Peer.Kind != "bot" || !p.ValidDelegationID(d.Request.ID) || d.Anchor == "" {
		return receipt, p.ErrForbidden
	}
	text := d.Request.Text + "\n\n请在本话题完成此任务。最终答复请 @ 发起请求的机器人，并以 [hb-result:" + d.Request.ID + "] 开头。只回复结果，不委派给其他机器人。"
	content, _ := json.Marshal(map[string]any{"zh_cn": map[string]any{"content": [][]map[string]string{{{"tag": "at", "user_id": d.Peer.ID}, {"tag": "text", "text": " " + text}}}}})
	body := im.NewReplyMessageReqBodyBuilder().MsgType("post").Content(string(content)).Uuid(d.Request.ID[:32]).ReplyInThread(true).Build()
	wire, _ := json.Marshal(body)
	if len(wire) > 28<<10 {
		return receipt, p.ErrInvalid
	}
	request := im.NewReplyMessageReqBuilder().MessageId(d.Anchor).Body(body).Build()
	ctx = context.WithValue(ctx, peerSendKey{}, new(atomic.Int32))
	response, err := s.send(ctx, request)
	if err != nil {
		return receipt, safeChannelError(err)
	}
	if response == nil || !response.Success() || response.Data == nil || value(response.Data.MessageId) == "" {
		return receipt, p.ErrUnavailable
	}
	return p.DelegationReceipt{Message: value(response.Data.MessageId), Thread: value(response.Data.ThreadId)}, nil
}

var resultMarker = regexp.MustCompile(`(?s)^\[hb-result:([a-f0-9]{64})\]\s*(.+)$`)

func (f *Frontend) acceptPeerReply(ctx context.Context, e *im.P2MessageReceiveV1) error {
	if e.EventV2Base == nil || e.EventV2Base.Header == nil || e.EventV2Base.Header.AppID != f.config.AppID || e.Event == nil || e.Event.Sender == nil || e.Event.Message == nil {
		return p.ErrForbidden
	}
	h, s, m := e.EventV2Base.Header, e.Event.Sender, e.Event.Message
	if value(s.SenderType) != "bot" || s.SenderId == nil || value(s.SenderId.OpenId) == "" || h.TenantKey == "" || value(s.TenantKey) != "" && value(s.TenantKey) != h.TenantKey || value(m.ChatType) != "group" || value(m.MessageId) == "" {
		return p.ErrForbidden
	}
	addressed := false
	for _, mention := range m.Mentions {
		if mention != nil && mention.Id != nil && value(mention.Id.OpenId) == f.config.BotOpenID {
			addressed = true
		}
	}
	if !addressed {
		return p.ErrForbidden
	}
	text, err := peerText(value(m.MessageType), value(m.Content))
	if err != nil {
		return err
	}
	for _, mention := range m.Mentions {
		if mention != nil && mention.Id != nil && value(mention.Id.OpenId) == f.config.BotOpenID && value(mention.Key) != "" {
			text = strings.ReplaceAll(text, value(mention.Key), "")
		}
	}
	match := resultMarker.FindStringSubmatch(strings.TrimSpace(text))
	if len(match) != 3 {
		return p.ErrForbidden
	}
	thread := value(m.ThreadId)
	if thread == "" {
		thread = value(m.RootId)
	}
	origin := p.Origin{Frontend: f.config.ID, Platform: "feishu", App: f.config.AppID, Tenant: h.TenantKey, Kind: "group", Chat: value(m.ChatId), Thread: thread, Actor: value(s.SenderId.OpenId)}
	return f.delegations.AcceptReply(ctx, p.AgentReply{ID: match[1], Origin: origin, Sender: p.Subject{Kind: "bot", Namespace: p.Key("feishu", f.config.AppID), ID: origin.Actor}, Message: value(m.MessageId), Text: strings.TrimSpace(match[2])})
}
func peerText(kind, raw string) (string, error) {
	if len(raw) > p.MaxPayload {
		return "", p.ErrInvalid
	}
	if kind == "text" {
		var content struct {
			Text string `json:"text"`
		}
		if json.Unmarshal([]byte(raw), &content) != nil {
			return "", p.ErrInvalid
		}
		return content.Text, nil
	}
	if kind != "post" {
		return "", p.ErrUnsupported
	}
	type post struct {
		Content [][]struct {
			Tag  string `json:"tag"`
			Text string `json:"text"`
		} `json:"content"`
	}
	var content post
	if json.Unmarshal([]byte(raw), &content) != nil {
		return "", p.ErrInvalid
	}
	if content.Content == nil {
		var localized map[string]json.RawMessage
		if json.Unmarshal([]byte(raw), &localized) != nil || len(localized) != 1 {
			return "", p.ErrInvalid
		}
		for _, value := range localized {
			if json.Unmarshal(value, &content) != nil {
				return "", p.ErrInvalid
			}
		}
	}
	var text strings.Builder
	for _, row := range content.Content {
		for _, node := range row {
			switch node.Tag {
			case "text", "md", "a":
				text.WriteString(node.Text)
			case "at":
			default:
				return "", p.ErrUnsupported
			}
		}
		text.WriteByte('\n')
	}
	return text.String(), nil
}
