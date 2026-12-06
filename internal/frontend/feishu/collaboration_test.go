package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/delegation"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	channel "github.com/larksuite/channel-sdk-go"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func collaborationConfig(c Config) CollaborationConfig {
	o := c.Routes[0].Origin
	return CollaborationConfig{Listen: "127.0.0.1:8081", TokenFile: "/private/synthetic-token", Config: delegation.Config{Peers: []p.AgentPeer{{ID: "research", Description: "Synthetic research agent", Subject: p.Subject{Kind: "bot", Namespace: p.Key("feishu", c.AppID), ID: "peer-synthetic"}, Origins: []p.Origin{o}}}}}
}
func TestPinnedSDKPeerMentionPostAndBotReplyContract(t *testing.T) {
	ctx := context.Background()
	c := configuration(filepath.Join(t.TempDir(), "frontend"))
	cfg := collaborationConfig(c)
	client := &fakeClient{}
	client.task = p.Task{ID: "parent-synthetic", Attempt: "attempt-synthetic", State: p.Running, Request: p.Request{RequestID: "trigger-synthetic", Origin: c.Routes[0].Origin}}
	f := openTest(t, c, client, func(context.Context, string, string, bool, string) error {
		t.Fatal("peer result used ordinary delivery")
		return nil
	})
	var sends atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"synthetic-token","expire":7200}`))
			return
		}
		sends.Add(1)
		var body im.ReplyMessageReqBody
		if r.Method != "POST" || r.URL.Path != "/open-apis/im/v1/messages/trigger-synthetic/reply" || json.NewDecoder(r.Body).Decode(&body) != nil || value(body.MsgType) != "post" || body.ReplyInThread == nil || !*body.ReplyInThread || len(value(body.Uuid)) != 32 {
			t.Error("invalid reply/UUID contract")
		}

		var content map[string]struct {
			Content [][]map[string]string `json:"content"`
		}
		if json.Unmarshal([]byte(value(body.Content)), &content) != nil {
			t.Fatal("bad post JSON")
		}
		nodes := content["zh_cn"].Content[0]
		if nodes[0]["tag"] != "at" || nodes[0]["user_id"] != "peer-synthetic" || nodes[1]["tag"] != "text" || !strings.Contains(nodes[1]["text"], "[hb-result:") {
			t.Fatal("no structured mention/correlation")
		}
		_, _ = w.Write([]byte(`{"code":0,"data":{"message_id":"sent-synthetic","thread_id":"thread-synthetic"}}`))
	}))
	defer server.Close()
	ch, err := channel.New("app-synthetic", "secret-synthetic", channel.WithOpenBaseURL(server.URL), channel.WithReqTimeout(time.Second), channel.WithLogger(quietLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	sender := peerSender{send: ch.RawClient().Im.Message.Reply}

	if err := f.enableCollaboration(ctx, cfg, sender); err != nil {
		t.Fatal(err)
	}
	r := p.DelegationRequest{Version: p.DelegationVersion, ID: p.Key("feishu-call"), Parent: client.task.ID, Attempt: client.task.Attempt, Origin: client.task.Request.Origin, Requester: p.UserSubject(client.task.Request.Origin), Target: "research", Text: "Synthetic task"}
	if _, err := f.delegations.SubmitDelegation(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := f.delegations.DispatchOnce(ctx); err != nil {
		t.Fatal(err)
	}
	// Feed actual pinned dispatcher JSON. post contains native at/text nodes.
	e := event(t, "peer-result", "unused")
	e.Event.Sender.SenderType = new("bot")
	e.Event.Sender.SenderId.OpenId = new("peer-synthetic")
	e.Event.Message.MessageType = new("post")
	e.Event.Message.Mentions = []*im.MentionEvent{{Key: new("@_user_1"), Id: &im.UserId{OpenId: new(c.BotOpenID)}}}
	body, _ := json.Marshal(map[string]any{"title": "Synthetic reply", "content": [][]map[string]string{{{"tag": "at", "user_id": c.BotOpenID}, {"tag": "text", "text": "[hb-result:" + r.ID + "] Synthetic result"}}}})
	e.Event.Message.Content = new(string(body))
	for _, mutate := range []func(*im.P2MessageReceiveV1){func(e *im.P2MessageReceiveV1) { e.Event.Sender.SenderType = new("user") }, func(e *im.P2MessageReceiveV1) { e.Event.Sender.SenderId.OpenId = new("untrusted-bot") }, func(e *im.P2MessageReceiveV1) { e.EventV2Base.Header.AppID = "other-app" }, func(e *im.P2MessageReceiveV1) { e.EventV2Base.Header.TenantKey = "other-tenant" }, func(e *im.P2MessageReceiveV1) { e.Event.Message.ThreadId = new("other-thread") }, func(e *im.P2MessageReceiveV1) { e.Event.Message.Mentions = nil }} {
		raw, _ := json.Marshal(e)
		var bad im.P2MessageReceiveV1
		_ = json.Unmarshal(raw, &bad)
		mutate(&bad)
		if err := f.Accept(ctx, &bad); err != nil {
			t.Fatal(err)
		}
		status, _ := f.delegations.DelegationStatus(ctx, r.ID)
		if status.State != "waiting" {
			t.Fatal("foreign result affected task", status)
		}
	}
	dispatch := dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(f.Accept)
	dispatch.Config.Logger = quietLogger{}
	raw, _ := json.Marshal(e)
	response := dispatch.Handle(ctx, &larkevent.EventReq{Header: map[string][]string{}, Body: raw})
	if response.StatusCode != 200 {
		t.Fatal("native bot event rejected")
	}
	if err := f.Accept(ctx, e); err != nil {
		t.Fatal(err)
	}
	status, err := f.delegations.DelegationStatus(ctx, r.ID)
	if err != nil || status.State != "reply_received" || status.Text != "Synthetic result" {
		t.Fatal(status, err)
	}
	if err = f.SubmitOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if client.submissions != 0 || client.controls != 0 || sends.Load() != 1 {
		t.Fatal("bot became human instruction or sent another handoff")
	}
}

func TestCollaborationRemainsOptInAndUsesExactThreadRoutes(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "frontend"))
	cfg := collaborationConfig(c)
	for _, mutate := range []func(*Config, *CollaborationConfig){func(_ *Config, cfg *CollaborationConfig) { cfg.Peers[0].Origins[0].Kind = "p2p" }, func(_ *Config, cfg *CollaborationConfig) { cfg.Peers[0].Origins[0].Thread = "" }, func(_ *Config, cfg *CollaborationConfig) { cfg.Peers[0].Origins[0].Actor = "other-user" }, func(c *Config, cfg *CollaborationConfig) { cfg.Peers[0].Subject.ID = c.BotOpenID }, func(_ *Config, cfg *CollaborationConfig) { cfg.Listen = "0.0.0.0:8081" }} {
		candidate := configuration(c.StateDir)
		bad := collaborationConfig(candidate)
		mutate(&candidate, &bad)
		candidate.Collaboration = &bad
		raw, _ := json.Marshal(candidate)
		if _, err := Parse(raw); !errors.Is(err, p.ErrInvalid) {
			t.Fatal("invalid collaboration admitted", err)
		}
	}
	c.Collaboration = &cfg
	raw, _ := json.Marshal(c)
	if _, err := Parse(raw); err != nil {
		t.Fatal("valid optional configuration rejected", err)
	}
	f := openTest(t, configuration(c.StateDir), &fakeClient{}, func(context.Context, string, string, bool, string) error { return nil })
	e := event(t, "unsolicited-bot", "/stop task-synthetic")
	e.Event.Sender.SenderType = new("bot")
	if err := f.Accept(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	var count int
	_ = f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_ingress").Scan(&count)
	if f.delegations != nil || count != 0 {
		t.Fatal("default bot policy changed")
	}
}

func TestPeerPostParsingRejectsAttachmentsAndDoesNotInventText(t *testing.T) {
	for _, raw := range []string{`{"content":[[{"tag":"img","image_key":"synthetic"}]]}`, `{"en_us":{"content":[]},"zh_cn":{"content":[]}}`, `{invalid}`} {
		if _, err := peerText("post", raw); err == nil {
			t.Fatal("unsupported post accepted")
		}
	}
	if _, err := peerText("image", `{}`); !errors.Is(err, p.ErrUnsupported) {
		t.Fatal("unsupported media accepted")
	}
	text, err := peerText("post", `{"zh_cn":{"content":[[{"tag":"text","text":"Synthetic"}]]}}`)
	if err != nil || strings.TrimSpace(text) != "Synthetic" {
		t.Fatal("localized post lost", err)
	}
}

func TestPinnedSDKCannotResubmitPeerHandoffOnTokenErrorOrLostResponse(t *testing.T) {
	for _, scenario := range []string{"invalid-token", "lost-response", "oversized-post"} {
		t.Run(scenario, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.Contains(r.URL.Path, "tenant_access_token") {
					_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"synthetic-token","expire":7200}`))
					return
				}
				calls.Add(1)
				if scenario == "lost-response" {
					conn, _, err := w.(http.Hijacker).Hijack()
					if err == nil {
						conn.Close()
					}
					return
				}
				_, _ = w.Write([]byte(`{"code":99991663,"msg":"private provider diagnostic"}`))
			}))
			defer server.Close()
			ch, err := channel.New("app-no-replay-"+scenario, "secret-synthetic", channel.WithOpenBaseURL(server.URL), channel.WithHTTPClient(&http.Client{Transport: peerRoundTripper{base: http.DefaultTransport}}), channel.WithLogger(quietLogger{}))
			if err != nil {
				t.Fatal(err)
			}
			o := configuration("/synthetic").Routes[0].Origin
			d := p.Delegation{Request: p.DelegationRequest{ID: p.Key("no-replay", scenario), Origin: o, Text: "Synthetic task"}, Peer: p.Subject{Kind: "bot", ID: "peer-synthetic"}, Anchor: "trigger-synthetic"}
			if scenario == "oversized-post" {
				d.Request.Text = strings.Repeat("<", p.MaxDelegationText)
			}
			_, err = (peerSender{send: ch.RawClient().Im.Message.Reply}).Send(context.Background(), d)
			if err == nil || strings.Contains(err.Error(), "private provider diagnostic") {
				t.Fatal("expected sanitized failure", err)
			}
			want := int32(1)
			if scenario == "oversized-post" {
				want = 0
			}
			if calls.Load() != want {
				t.Fatal("SDK resubmitted external operation", calls.Load())
			}
		})
	}
}
