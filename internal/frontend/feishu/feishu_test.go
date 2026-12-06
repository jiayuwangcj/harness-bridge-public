package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	channel "github.com/larksuite/channel-sdk-go"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type fakeClient struct {
	offline     bool
	submissions int
	controls    int
	ack         int
	task        p.Task
	deliveries  []p.Delivery
}

func (c *fakeClient) Submit(_ context.Context, r p.Request) (p.Task, error) {
	if c.offline {
		return p.Task{}, p.ErrUnavailable
	}
	c.submissions++
	c.task = p.Task{ID: "task-synthetic", Attempt: "attempt-synthetic", Request: r, State: p.Running}
	return c.task, nil
}
func (c *fakeClient) Get(context.Context, string) (p.Task, error) { return c.task, nil }
func (c *fakeClient) Control(_ context.Context, _ string, control p.Control) (p.ControlReceipt, error) {
	c.controls++
	return p.ControlReceipt{Control: control, Status: "queued"}, nil
}
func (c *fakeClient) Deliveries(context.Context) ([]p.Delivery, error) { return c.deliveries, nil }
func (c *fakeClient) AckDelivery(context.Context, string) error {
	c.ack++
	c.deliveries = nil
	return nil
}
func configuration(root string) Config {
	origin := p.Origin{Frontend: "front-synthetic", Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "group", Chat: "chat-synthetic", Thread: "thread-synthetic", Actor: "user-synthetic"}
	return Config{ID: origin.Frontend, AppID: origin.App, BotOpenID: "bot-synthetic", StateDir: root, Routes: []Route{{Binding: &p.WorkspaceBinding{Workspace: "workspace-synthetic", Path: root}, Origin: origin, Target: p.Target{Node: "node-synthetic", Provider: "dsh-synthetic", Capability: "agent.dsh.turn.v1"}, Workspace: "workspace-synthetic", Session: "session-synthetic", Continuous: true}}}
}
func event(t *testing.T, id, text string) *im.P2MessageReceiveV1 {
	t.Helper()
	content, _ := json.Marshal(map[string]string{"text": text})
	raw, _ := json.Marshal(map[string]any{"schema": "2.0", "header": map[string]string{"event_id": "event-" + id, "event_type": "im.message.receive_v1", "app_id": "app-synthetic", "tenant_key": "tenant-synthetic"}, "event": map[string]any{"sender": map[string]any{"sender_id": map[string]string{"open_id": "user-synthetic"}, "sender_type": "user", "tenant_key": "tenant-synthetic"}, "message": map[string]any{"message_id": id, "chat_id": "chat-synthetic", "chat_type": "group", "thread_id": "thread-synthetic", "parent_id": "different-parent", "message_type": "text", "content": string(content)}}})
	var e im.P2MessageReceiveV1
	if err := json.Unmarshal(raw, &e); err != nil {
		t.Fatal(err)
	}
	return &e
}
func openTest(t *testing.T, c Config, client *fakeClient, reply Reply) *Frontend {
	t.Helper()
	f, err := Open(context.Background(), c, client, reply)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}
func TestSDKEventContractExplicitIdentityAndMention(t *testing.T) {
	ctx := context.Background()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &fakeClient{offline: true}
	f := openTest(t, c, client, func(context.Context, string, string, bool, string) error { return nil })
	e := event(t, "message-a", "hello")
	in, err := f.Normalize(e)
	if err != nil || in.Request.Origin != c.Routes[0].Origin {
		t.Fatal("lost explicit identity or used parent id", err)
	}
	dispatch := dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(f.Accept)
	dispatch.Config.Logger = quietLogger{}
	raw, _ := json.Marshal(e)
	response := dispatch.Handle(ctx, &larkevent.EventReq{Header: map[string][]string{}, Body: raw})
	if response.StatusCode != 200 {
		t.Fatal("SDK rejected native event shape")
	}
	if err = f.SubmitOnce(ctx); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("did not durably retain offline submission")
	}
	for _, mutate := range []func(*im.P2MessageReceiveV1){func(e *im.P2MessageReceiveV1) { e.EventV2Base.Header.TenantKey = "other" }, func(e *im.P2MessageReceiveV1) { e.EventV2Base.Header.AppID = "other" }, func(e *im.P2MessageReceiveV1) { e.Event.Sender.SenderId.OpenId = new("other") }, func(e *im.P2MessageReceiveV1) { e.Event.Message.ChatType = new("p2p") }, func(e *im.P2MessageReceiveV1) { e.Event.Message.ThreadId = new("other") }, func(e *im.P2MessageReceiveV1) { e.Event.Sender.SenderType = new("bot") }} {
		candidate := event(t, "message-b", "hello")
		mutate(candidate)
		if _, err = f.Normalize(candidate); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("admitted another identity")
		}
	}
	f.config.Routes[0].Continuous = false
	if _, err = f.Normalize(e); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("group without mention admitted")
	}
	e.Event.Message.Mentions = []*im.MentionEvent{{Key: new("@_user_1"), Id: &im.UserId{OpenId: new("bot-synthetic")}}}
	e.Event.Message.Content = new(`{"text":"@_user_1 hello"}`)
	if in, err = f.Normalize(e); err != nil || in.Text != "hello" {
		t.Fatal("exact bot mention not recognized")
	}
	e.Event.Message.Mentions[0].Id.OpenId = new("other-bot")
	if _, err = f.Normalize(e); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("other bot mention admitted")
	}
}
func TestDurableIngressControlsAndDeliveryRecovery(t *testing.T) {
	ctx := context.Background()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &fakeClient{offline: true}
	calls := 0
	fail := true
	var uuids []string
	reply := func(_ context.Context, to, uuid string, thread bool, raw string) error {
		calls++
		uuids = append(uuids, uuid)
		if to == "" || !thread || !json.Valid([]byte(raw)) {
			t.Fatal("bad reply envelope")
		}
		if fail {
			return p.ErrUnavailable
		}
		return nil
	}
	f, err := Open(ctx, c, client, reply)
	if err != nil {
		t.Fatal(err)
	}
	e := event(t, "message-a", "hello")
	if err = f.Accept(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err = f.Accept(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err = f.SubmitOnce(ctx); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("expected offline transport")
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	f = openTest(t, c, client, reply)
	client.offline = false
	if err = f.SubmitOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if err = f.SubmitOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if client.submissions != 1 || calls != 0 {
		t.Fatal("ingress replay or platform delivery blocked admission")
	}
	// An unsent receipt must not hold a stop behind the outgoing transport.
	if err = f.Accept(ctx, event(t, "message-stop", "/stop task-synthetic")); err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(ctx); err != nil || client.controls != 1 {
		t.Fatal("stop blocked by failed receipt", err)
	}
	_ = f.ControlOnce(ctx)
	if client.controls != 1 {
		t.Fatal("control replayed")
	}
	client.task.Request.Origin.Actor = "other-user"
	_ = f.Accept(ctx, event(t, "message-stop-other", "/stop task-synthetic"))
	_ = f.ControlOnce(ctx)
	if client.controls != 1 {
		t.Fatal("cross-session control")
	}
	client.task.Request.Origin = c.Routes[0].Origin
	result := p.Result{Output: json.RawMessage(`{"text":"answer <at id=all>bad</at>"}`), Model: "deepseek-official/deepseek-flash"}
	client.deliveries = []p.Delivery{{ID: "delivery-synthetic", TaskID: client.task.ID, Origin: c.Routes[0].Origin, State: p.Succeeded, Result: &result}}
	if err = f.DeliverOnce(ctx); err == nil || client.ack != 0 {
		t.Fatal("failed platform send acknowledged")
	}
	first := uuids[len(uuids)-1]
	fail = false
	if err = f.DeliverOnce(ctx); err != nil || client.ack != 1 {
		t.Fatal("delivery not recovered", err)
	}
	if uuids[len(uuids)-1] != first || client.submissions != 1 {
		t.Fatal("retry changed UUID or replayed inference")
	}
	count := calls
	if err = f.Deliver(ctx, p.Delivery{ID: "delivery-synthetic", TaskID: client.task.ID, Origin: c.Routes[0].Origin, State: p.Succeeded, Result: &result}); err != nil || calls != count {
		t.Fatal("sent delivery repeated", err)
	}
	// Drain the independent admission/control receipts.
	for range 3 {
		if err = f.ReceiptOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
func TestUncertainDeliveryStopsBeforePlatformDedupExpires(t *testing.T) {
	ctx := context.Background()
	calls := 0
	c := configuration(filepath.Join(t.TempDir(), "front"))
	f := openTest(t, c, &fakeClient{}, func(context.Context, string, string, bool, string) error { calls++; return p.ErrUnavailable })
	_ = f.send(ctx, "uncertain", "message-test", true, "answer")
	_, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_sent SET first_attempt=?", time.Now().Add(-time.Hour).UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	if err = f.send(ctx, "uncertain", "message-test", true, "answer"); err == nil || calls != 1 {
		t.Fatal("repeated an uncertain send beyond UUID window")
	}
}
func TestTextSplittingPreservesUnicodeAndSafeCard(t *testing.T) {
	text := strings.Repeat("中文🙂", 10000)
	chunks := split(text, 10000)
	if strings.Join(chunks, "") != text {
		t.Fatal("text corrupted")
	}
	for _, chunk := range chunks {
		if len(chunk) > 10000 {
			t.Fatal("card chunk too large")
		}
	}
}
func TestOfficialSDKReplyContract(t *testing.T) {
	ctx := context.Background()
	calls := 0
	fail := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			_, _ = w.Write([]byte(`{"code":0,"tenant_access_token":"fake-token","expire":7200}`))
			return
		}
		if strings.TrimSuffix(r.URL.Path, "/") == "/open-apis/bot/v3/info" {
			_, _ = w.Write([]byte(`{"code":0,"bot":{"open_id":"bot-synthetic","app_name":"synthetic","activate_status":2}}`))
			return
		}
		if r.URL.Path != "/open-apis/im/v1/messages/message-synthetic/reply" || r.Method != "POST" {
			t.Error("unexpected SDK route")
		}
		var body im.ReplyMessageReqBody
		if json.NewDecoder(r.Body).Decode(&body) != nil || body.Uuid == nil || *body.Uuid != "stable-synthetic-uuid" || body.ReplyInThread == nil || !*body.ReplyInThread || body.MsgType == nil || *body.MsgType != "interactive" || body.Content == nil || !json.Valid([]byte(*body.Content)) {
			t.Error("SDK lost reply identity or thread")
		}
		calls++
		if fail {
			_, _ = w.Write([]byte(`{"code":230011,"msg":"private diagnostic must not escape"}`))
			return
		}
		_, _ = w.Write([]byte(`{"code":0,"data":{"message_id":"reply-synthetic"}}`))
	}))
	defer server.Close()
	ch, err := channel.New("sdk-reply-test-app", "fake-secret", channel.WithOpenBaseURL(server.URL), channel.WithReqTimeout(time.Second), channel.WithLogger(quietLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	if identity := ch.GetBotIdentity(ctx); identity == nil || identity.OpenID != "bot-synthetic" {
		t.Fatal("Channel identity contract")
	}
	reply := replyTransport(ch.RawClient().Im.Message.Reply)
	if err := reply(ctx, "message-synthetic", "stable-synthetic-uuid", true, `{"elements":[]}`); err != nil {
		t.Fatal(err)
	}
	fail = true
	if err := reply(ctx, "message-synthetic", "stable-synthetic-uuid", true, `{"elements":[]}`); err == nil || !strings.Contains(err.Error(), "target_revoked") || strings.Contains(err.Error(), "private diagnostic") {
		t.Fatal("SDK classification or privacy contract")
	}
	if calls != 2 {
		t.Fatal("unexpected API retries")
	}
}
func TestRevokedRoutesBlockPendingExecutionAndReceipts(t *testing.T) {
	ctx := context.Background()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &fakeClient{}
	sends := 0
	f := openTest(t, c, client, func(context.Context, string, string, bool, string) error { sends++; return nil })
	_ = f.Accept(ctx, event(t, "revoked-message", "hello"))
	f.config.Routes = nil
	if err := f.SubmitOnce(ctx); err != nil || client.submissions != 0 {
		t.Fatal("revoked ingress executed")
	}
	f.config = c
	_ = f.Accept(ctx, event(t, "receipt-message", "hello"))
	_ = f.SubmitOnce(ctx)
	f.config.Routes = nil
	if err := f.ReceiptOnce(ctx); err != nil || sends != 0 {
		t.Fatal("receipt sent after revocation")
	}
	if err := f.Deliver(ctx, p.Delivery{ID: "revoked-result", TaskID: client.task.ID, Origin: client.task.Request.Origin, State: p.Succeeded}); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("result sent after revocation")
	}
}
