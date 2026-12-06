package delegate

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/delegation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type parent struct{ task p.Task }

func (v parent) Get(context.Context, string) (p.Task, error) { return v.task, nil }

type send func(context.Context, p.Delegation) (p.DelegationReceipt, error)

func (v send) Send(ctx context.Context, d p.Delegation) (p.DelegationReceipt, error) {
	return v(ctx, d)
}
func setup(t *testing.T, loseResponse bool) (port.ToolSource, *delegation.Service, port.Invocation, <-chan struct{}, *atomic.Int32) {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	token := strings.Repeat("synthetic-private-token-", 2)
	path := filepath.Join(root, "token")
	if err := os.WriteFile(path, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	o := p.Origin{Frontend: "front-synthetic", Platform: "synthetic", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "group", Chat: "chat-synthetic", Thread: "thread-synthetic", Actor: "user-synthetic"}
	task := p.Task{ID: "parent-synthetic", Attempt: "attempt-synthetic", State: p.Running, Request: p.Request{Origin: o, RequestID: "message-synthetic"}}
	db, err := drivers.SQLite(ctx, filepath.Join(root, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	peer := p.AgentPeer{ID: "research", Subject: p.Subject{Kind: "bot", Namespace: p.Key(o.Platform, o.App), ID: "peer-synthetic"}, Origins: []p.Origin{o}}
	svc, err := delegation.Open(ctx, db, delegation.Config{Peers: []p.AgentPeer{peer}}, parent{task}, map[string]port.PeerTransport{"research": send(func(_ context.Context, d p.Delegation) (p.DelegationReceipt, error) {
		return p.DelegationReceipt{Message: "sent-synthetic", Thread: d.Request.Origin.Thread}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := delegation.Handler(svc, token)
	if err != nil {
		t.Fatal(err)
	}
	submitted := make(chan struct{}, 10)
	posts := new(atomic.Int32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/v1/delegations" {
			posts.Add(1)
			if loseResponse {
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, r)
				conn, _, e := w.(http.Hijacker).Hijack()
				if e == nil {
					conn.Close()
				}
				submitted <- struct{}{}
				return
			}
			handler.ServeHTTP(w, r)
			submitted <- struct{}{}
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	cfg := Config{ID: "peers", Endpoint: server.URL, TokenFile: path, AllowInsecureHTTP: true, TimeoutSeconds: 2, Grants: []Grant{{Origin: o, Targets: []Target{{ID: "research", Description: "Synthetic research"}}}}}
	raw, _ := json.Marshal(cfg)
	source, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	return source, svc, port.Invocation{Task: task}, submitted, posts
}
func TestToolHandoffRoundTripAndLostSubmitResponseAreNotReplayed(t *testing.T) {
	for _, lose := range []bool{false, true} {
		t.Run(map[bool]string{false: "normal", true: "lost-submit-response"}[lose], func(t *testing.T) {
			source, svc, in, submitted, posts := setup(t, lose)
			tools := source.Bind(in)
			if len(tools) != 3 {
				t.Fatal("missing bound tools")
			}
			listed, err := tools[0].Call(context.Background(), port.ToolCall{Arguments: json.RawMessage(`{}`)})
			if err != nil || !strings.Contains(string(listed), "research") || strings.Contains(string(listed), "app-synthetic") {
				t.Fatal("target list leaked identities", err)
			}
			done := make(chan struct {
				raw json.RawMessage
				err error
			}, 1)
			go func() {
				raw, err := tools[1].Call(context.Background(), port.ToolCall{ID: "native-tool-1", Arguments: json.RawMessage(`{"target":"research","text":"Synthetic task"}`)})
				done <- struct {
					raw json.RawMessage
					err error
				}{raw, err}
			}()
			select {
			case <-submitted:
			case <-time.After(time.Second):
				t.Fatal("not submitted")
			}
			if err = svc.DispatchOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			o := in.Task.Request.Origin
			o.Actor = "peer-synthetic"
			reply := p.AgentReply{ID: p.Key(in.Task.ID, in.Task.Attempt, "native-tool-1"), Origin: o, Sender: p.Subject{Kind: "bot", Namespace: p.Key(o.Platform, o.App), ID: o.Actor}, Message: "reply-synthetic", Text: "Synthetic answer"}
			if err = svc.AcceptReply(context.Background(), reply); err != nil {
				t.Fatal(err)
			}
			select {
			case result := <-done:
				var status p.DelegationStatus
				_ = json.Unmarshal(result.raw, &status)
				if result.err != nil || status.State != "reply_received" || status.Text != "Synthetic answer" {
					t.Fatal(status, result.err)
				}
			case <-time.After(time.Second):
				t.Fatal("tool did not receive reply")
			}
			if posts.Load() != 1 {
				t.Fatal("submission repeated after response loss")
			}
		})
	}
}

func TestToolBindingSelectorsAndCancellationAreIsolated(t *testing.T) {
	source, svc, in, submitted, _ := setup(t, false)
	for _, mutate := range []func(*p.Origin){func(o *p.Origin) { o.Frontend = "other" }, func(o *p.Origin) { o.Platform = "other" }, func(o *p.Origin) { o.App = "other" }, func(o *p.Origin) { o.Tenant = "other" }, func(o *p.Origin) { o.Kind = "p2p" }, func(o *p.Origin) { o.Chat = "other" }, func(o *p.Origin) { o.Thread = "other" }, func(o *p.Origin) { o.Actor = "other" }} {
		bad := in
		mutate(&bad.Task.Request.Origin)
		if len(source.Bind(bad)) != 0 {
			t.Fatal("tool crossed origin boundary")
		}
	}
	bad := in
	bad.Task.Request.Parent = "parent"
	if len(source.Bind(bad)) != 0 {
		t.Fatal("recursive child received delegation tool")
	}
	tool := source.Bind(in)[1]
	for _, args := range []string{`{"target":"unknown","text":"x"}`, `{"target":"research","text":"x","chat":"other"}`, `{"target":"research","text":"x","requester":"other"}`, `null`, `{"target":"research","text":" "}`} {
		if _, err := tool.Call(context.Background(), port.ToolCall{ID: "invalid-call", Arguments: json.RawMessage(args)}); err == nil {
			t.Fatal("selector/invalid args admitted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := tool.Call(ctx, port.ToolCall{ID: "cancel-call", Arguments: json.RawMessage(`{"target":"research","text":"Synthetic task"}`)})
		done <- err
	}()
	<-submitted
	cancel()
	select {
	case <-done:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("local cancellation did not settle")
	}
	status, err := svc.DelegationStatus(context.Background(), p.Key(in.Task.ID, in.Task.Attempt, "cancel-call"))
	if err != nil || status.State != "cancelled" {
		t.Fatal("owner cancellation not recorded", status, err)
	}
	if err = svc.DispatchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestGatewayAuthenticationRedirectsAndCredentialRevocation(t *testing.T) {
	toolSource, _, in, _, _ := setup(t, false)
	s := toolSource.(*source)
	var followed atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { followed.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	client, err := delegation.NewClient(redirect.URL, strings.Repeat("s", 32), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.DelegationStatus(context.Background(), p.Key("redirect")); !errors.Is(err, p.ErrUnavailable) || followed.Load() != 0 {
		t.Fatal("followed redirect with credentials")
	}
	wrong, err := delegation.NewClient(s.config.Endpoint, strings.Repeat("bad", 12), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = wrong.DelegationStatus(context.Background(), p.Key("unknown")); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("missing gateway authentication")
	}
	if _, err = delegation.NewClient(s.config.Endpoint, strings.Repeat("s", 32), false); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("insecure HTTP allowed by default")
	}
	if err = os.Chmod(s.config.TokenFile, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = toolSource.Bind(in)[1].Call(context.Background(), port.ToolCall{ID: "revoked", Arguments: json.RawMessage(`{"target":"research","text":"Synthetic task"}`)}); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("revoked credential file used")
	}
}
