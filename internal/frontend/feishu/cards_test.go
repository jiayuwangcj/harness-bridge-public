package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	channel "github.com/larksuite/channel-sdk-go"
)

func TestCardSDKSendUpdateAndSanitizedRejection(t *testing.T) {
	var calls atomic.Int32
	reject := false
	o := p.CardOperation{Version: p.CardVersion, ID: p.Key("send"), Parent: "task", Attempt: "attempt", Origin: configuration("/synthetic").Routes[0].Origin, Action: "send", Card: &p.CardContent{Title: "Title", Text: "Example: `![alt](https://example.com/a.png)`", Buttons: []p.CardButton{{Text: "Open", URL: "https://example.com"}}}}
	task := p.Task{Request: p.Request{RequestID: "trusted-anchor", Origin: o.Origin}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			Thread  bool   `json:"reply_in_thread"`
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			t.Error("invalid request")
		}
		if r.Method == "POST" {
			if r.URL.Path != "/open-apis/im/v1/messages/trusted-anchor/reply" || body.MsgType != "interactive" || body.UUID != o.ID[:32] || !body.Thread {
				t.Error("wrong target/dedup/thread")
			}
		} else if r.Method != "PATCH" || r.URL.Path != "/open-apis/im/v1/messages/owned-message" {
			t.Error("unowned target")
		}
		var card map[string]any
		if json.Unmarshal([]byte(body.Content), &card) != nil {
			t.Error("invalid card")
		}
		if !strings.Contains(body.Content, `"plain_text"`) || !strings.Contains(body.Content, `"tag":"button"`) || strings.Contains(body.Content, `"tag":"markdown"`) {
			t.Error("image code or buttons rendered incorrectly")
		}
		if reject {
			w.Write([]byte(`{"code":230011,"msg":"private upstream diagnostic"}`))
			return
		}
		w.Write([]byte(`{"code":0,"data":{"message_id":"owned-message"}}`))
	}))
	defer srv.Close()
	ch, e := channel.New("card-sdk-synthetic", "secret", channel.WithOpenBaseURL(srv.URL), channel.WithHTTPClient(&http.Client{Transport: peerRoundTripper{base: http.DefaultTransport}}), channel.WithLogger(quietLogger{}))
	if e != nil {
		t.Fatal(e)
	}
	s := cardSender{send: ch.RawClient().Im.Message.Reply, patch: ch.RawClient().Im.Message.Patch}
	m, e := s.Apply(context.Background(), o, task, "")
	if e != nil || m != "owned-message" {
		t.Fatal("send failed", e)
	}
	o.Action = "update"
	o.Handle = o.ID
	o.ID = p.Key("update")
	if m, e = s.Apply(context.Background(), o, task, m); e != nil || m != "owned-message" {
		t.Fatal("update failed", e)
	}
	reject = true
	_, e = s.Apply(context.Background(), o, task, m)
	var denied *port.CardRejected
	if !errors.As(e, &denied) || denied.Code != "feishu_api_230011" || strings.Contains(e.Error(), "private") {
		t.Fatal("rejection not sanitized", e)
	}
	if calls.Load() != 3 {
		t.Fatal("unexpected request replay")
	}
}
func TestCardSDKCannotReplaySendOrUpdateOnLostResponseOrTokenError(t *testing.T) {
	for _, action := range []string{"send", "update"} {
		for _, scenario := range []string{"lost-response", "invalid-token"} {
			t.Run(action+"/"+scenario, func(t *testing.T) {
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if strings.Contains(r.URL.Path, "tenant_access_token") {
						w.Write([]byte(`{"code":0,"tenant_access_token":"synthetic-token","expire":7200}`))
						return
					}
					calls.Add(1)
					if scenario == "lost-response" {
						conn, _, e := w.(http.Hijacker).Hijack()
						if e == nil {
							conn.Close()
						}
						return
					}
					w.Write([]byte(`{"code":99991663,"msg":"private"}`))
				}))
				defer srv.Close()
				ch, e := channel.New("card-no-replay-"+action+scenario, "secret", channel.WithOpenBaseURL(srv.URL), channel.WithHTTPClient(&http.Client{Transport: peerRoundTripper{base: http.DefaultTransport}}), channel.WithLogger(quietLogger{}))
				if e != nil {
					t.Fatal(e)
				}
				o := p.CardOperation{Version: p.CardVersion, ID: p.Key(action, scenario), Parent: "task", Attempt: "attempt", Origin: configuration("/synthetic").Routes[0].Origin, Action: action, Card: &p.CardContent{Text: "Test"}}
				if action == "update" {
					o.Handle = p.Key("owned")
				}
				_, e = (cardSender{send: ch.RawClient().Im.Message.Reply, patch: ch.RawClient().Im.Message.Patch}).Apply(context.Background(), o, p.Task{Request: p.Request{Origin: o.Origin, RequestID: "anchor"}}, "owned-message")
				if e == nil || calls.Load() != 1 {
					t.Fatal("SDK resubmitted card mutation", calls.Load(), e)
				}
			})
		}
	}
}
