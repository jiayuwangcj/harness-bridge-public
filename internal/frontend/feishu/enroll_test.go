package feishu

import (
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"testing"
	"time"
)

func TestPairingRequiresPrivateProofAndExactPlatformScope(t *testing.T) {
	bot := port.ManagedBot{ID: "child-front-synthetic", Owner: p.Origin{Tenant: "tenant-synthetic"}, Credentials: port.BotCredentials{App: "app-synthetic"}, PairCode: "proof-synthetic", PairExpires: time.Now().Add(time.Hour)}
	makeEvent := func() *im.P2MessageReceiveV1 {
		e := event(t, "pairing-synthetic", "/pair proof-synthetic")
		e.Event.Message.ChatType = new("p2p")
		e.Event.Message.ThreadId = nil
		e.Event.Message.RootId = nil
		return e
	}
	for name, mutate := range map[string]func(*im.P2MessageReceiveV1){"app": func(e *im.P2MessageReceiveV1) { e.EventV2Base.Header.AppID = "other" }, "tenant": func(e *im.P2MessageReceiveV1) { e.EventV2Base.Header.TenantKey = "other" }, "sender_tenant": func(e *im.P2MessageReceiveV1) { e.Event.Sender.TenantKey = new("other") }, "bot_sender": func(e *im.P2MessageReceiveV1) { e.Event.Sender.SenderType = new("bot") }, "group": func(e *im.P2MessageReceiveV1) { e.Event.Message.ChatType = new("group") }, "thread": func(e *im.P2MessageReceiveV1) { e.Event.Message.ThreadId = new("thread-synthetic") }, "proof": func(e *im.P2MessageReceiveV1) {
		raw, _ := json.Marshal(map[string]string{"text": "/pair wrong"})
		e.Event.Message.Content = new(string(raw))
	}} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			capture := &ManagedEnrollment{Bot: bot, Commit: func(p.Origin) error { calls++; return nil }}
			e := makeEvent()
			mutate(e)
			if capture.Accept(context.Background(), e) != nil || calls != 0 {
				t.Fatal("admitted invalid pairing")
			}
		})
	}
	calls := 0
	capture := &ManagedEnrollment{Bot: bot, Commit: func(o p.Origin) error {
		calls++
		if o.Frontend != bot.ID || o.Actor != "user-synthetic" || o.Chat != "chat-synthetic" {
			t.Fatal("lost explicit route identity")
		}
		return nil
	}}
	if capture.Accept(context.Background(), makeEvent()) != nil || capture.Accept(context.Background(), makeEvent()) != nil || calls != 1 {
		t.Fatal("pairing proof reused")
	}
	bot.PairExpires = time.Now().Add(-time.Second)
	capture = &ManagedEnrollment{Bot: bot, Commit: func(p.Origin) error { t.Fatal("expired proof accepted"); return nil }}
	_ = capture.Accept(context.Background(), makeEvent())
}
