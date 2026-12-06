package feishu

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"github.com/gorilla/websocket"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"github.com/larksuite/oapi-sdk-go/v3/ws"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ManagedEnrollment has no task client, model or outgoing transport. A pairing
// message is consumed here and cannot be submitted as an agent task.
type ManagedEnrollment struct {
	Bot      port.ManagedBot
	Commit   func(p.Origin) error
	mu       sync.Mutex
	accepted bool
	ready    chan struct{}
}

func (e *ManagedEnrollment) Accept(_ context.Context, event *im.P2MessageReceiveV1) error {
	if event == nil || event.EventV2Base == nil || event.EventV2Base.Header == nil || event.Event == nil || event.Event.Message == nil || event.Event.Sender == nil {
		return nil
	}
	h, s, m := event.EventV2Base.Header, event.Event.Sender, event.Event.Message
	if h.AppID != e.Bot.Credentials.App || h.TenantKey != e.Bot.Owner.Tenant || value(s.SenderType) != "user" || s.SenderId == nil || value(s.SenderId.OpenId) == "" || value(s.TenantKey) != "" && value(s.TenantKey) != h.TenantKey || value(m.ChatType) != "p2p" || messageThread(m) != "" || value(m.MessageId) == "" || value(m.MessageType) != "text" || time.Now().After(e.Bot.PairExpires) {
		return nil
	}
	var content struct {
		Text string `json:"text"`
	}
	if json.Unmarshal([]byte(value(m.Content)), &content) != nil || e.Bot.PairCode == "" || subtle.ConstantTimeCompare([]byte(strings.TrimSpace(content.Text)), []byte("/pair "+e.Bot.PairCode)) != 1 {
		return nil
	}
	origin := p.Origin{Frontend: e.Bot.ID, Platform: "feishu", App: h.AppID, Tenant: h.TenantKey, Kind: "p2p", Chat: value(m.ChatId), Actor: value(s.SenderId.OpenId)}
	if origin.Validate() != nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.accepted {
		return nil
	}
	if e.Commit == nil || e.Commit(origin) != nil {
		return p.ErrUnavailable
	}
	e.accepted = true
	if e.ready != nil {
		close(e.ready)
	}
	return nil
}
func EnrollManagedBot(ctx context.Context, bot port.ManagedBot, commit func(p.Origin) error) error {
	capture := &ManagedEnrollment{Bot: bot, Commit: commit, ready: make(chan struct{})}
	events := dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(capture.Accept)
	events.Config.Logger = quietLogger{}
	connection := &connectionFile{directory: bot.StateDir}
	_ = connection.Write("pairing_starting", 0)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	update := func(state string) { _ = connection.Write(state, 0) }
	socket := ws.NewClient(bot.Credentials.App, bot.Credentials.Secret, ws.WithEventHandler(events), ws.WithLogger(quietLogger{}),
		ws.WithHttpClient(&http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}),
		ws.WithWebSocketDialer(&websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: 15 * time.Second}),
		ws.WithOnReady(func() { update("pairing_connected") }), ws.WithOnReconnected(func() { update("pairing_connected") }), ws.WithOnDisconnected(func() { update("pairing_disconnected") }))
	done := make(chan error, 1)
	go func() { done <- socket.Start(runCtx) }()
	select {
	case <-capture.ready:
		cancel()
		<-done
		return nil
	case <-ctx.Done():
		cancel()
		<-done
		return ctx.Err()
	case <-done:
		return p.ErrUnavailable
	}
}
