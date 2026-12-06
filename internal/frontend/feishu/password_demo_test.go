package feishu

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	channel "github.com/larksuite/channel-sdk-go"
)

func TestPasswordDemoUsesNativeFieldWithoutCallback(t *testing.T) {
	var calls atomic.Int32
	origin := configuration("/synthetic").Routes[0].Origin
	op := p.CardOperation{Version: p.CardVersion, ID: p.Key("password-demo"), Parent: "task", Attempt: "attempt", Origin: origin, Action: "send", Card: &p.CardContent{Text: passwordDemoValue}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			w.Write([]byte(`{"code":0,"tenant_access_token":"synthetic-token","expire":7200}`))
			return
		}
		calls.Add(1)
		var body struct {
			MsgType string `json:"msg_type"`
			Content string `json:"content"`
			UUID    string `json:"uuid"`
		}
		var card struct {
			Schema string                              `json:"schema"`
			Body   struct{ Elements []map[string]any } `json:"body"`
		}
		if r.URL.Path != "/open-apis/im/v1/messages/trusted-anchor/reply" || json.NewDecoder(r.Body).Decode(&body) != nil || body.MsgType != "interactive" || body.UUID != op.ID[:32] || json.Unmarshal([]byte(body.Content), &card) != nil || card.Schema != "2.0" || len(card.Body.Elements) != 2 {
			t.Error("invalid native interactive reply")
		} else {
			field := card.Body.Elements[1]
			if field["tag"] != "input" || field["input_type"] != "password" || field["behaviors"] != nil || !strings.Contains(body.Content, passwordDemoValue) {
				t.Error("missing isolated password demo field")
			}
		}
		w.Write([]byte(`{"code":0,"data":{"message_id":"demo-owned-message"}}`))
	}))
	defer server.Close()
	ch, err := channel.New("demo-fixture", "synthetic", channel.WithOpenBaseURL(server.URL), channel.WithLogger(quietLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	sender := cardSender{send: ch.RawClient().Im.Message.Reply, render: renderPasswordDemo}
	task := p.Task{Request: p.Request{RequestID: "trusted-anchor", Origin: origin}}
	message, err := sender.Apply(t.Context(), op, task, "")
	if err != nil || message != "demo-owned-message" || calls.Load() != 1 {
		t.Fatalf("password demo reply = %s/%v", message, err)
	}
	op.Card.Title = "user-supplied title"
	if _, err := sender.Apply(t.Context(), op, task, ""); err == nil || calls.Load() != 1 {
		t.Fatal("demo accepted caller-supplied content")
	}
}
