package conversation

import (
	"context"
	"encoding/json"
	api "github.com/jiayuwangcj/harness-bridge-public/internal/conversation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type parent struct{ task p.Task }

func (q parent) Get(context.Context, string) (p.Task, error) { return q.task, nil }

type transport struct{ calls int }

func (s *transport) Apply(_ context.Context, o p.CardOperation, t p.Task, m string) (string, error) {
	s.calls++
	if t.Request.RequestID != "trusted-anchor" {
		panic("unbound anchor")
	}
	return "private-message", nil
}
func TestToolHTTPJournalRoundTripAndIsolation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	db, e := drivers.SQLite(ctx, filepath.Join(root, "cards.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	o := p.Origin{Frontend: "front", Platform: "synthetic", App: "app", Tenant: "tenant", Kind: "p2p", Chat: "chat", Actor: "actor"}
	task := p.Task{ID: "task", Attempt: "attempt", State: p.Running, Request: p.Request{Origin: o, RequestID: "trusted-anchor"}}
	send := &transport{}
	s, e := api.Open(ctx, db, []p.Origin{o}, parent{task}, send)
	if e != nil {
		t.Fatal(e)
	}
	token := strings.Repeat("x", 40)
	h, e := api.Handler(s, token)
	if e != nil {
		t.Fatal(e)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	f := filepath.Join(root, "token")
	if e = os.WriteFile(f, []byte(token), 0600); e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(Config{Endpoint: server.URL, AllowInsecureHTTP: true, TokenFile: f, Origins: []p.Origin{o}})
	source, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	in := port.Invocation{Task: task}
	tool := source.Bind(in)[0]
	call := port.ToolCall{ID: "send", Arguments: json.RawMessage(`{"action":"send","card":{"title":"Test","text":"Hello","buttons":[{"text":"Docs","url":"https://example.com"}]}}`)}
	value, e := tool.Call(ctx, call)
	if e != nil {
		t.Fatal(e)
	}
	var result p.CardStatus
	json.Unmarshal(value, &result)
	if result.State != "delivered" || result.Handle != p.Key("task", "attempt", "send") || strings.Contains(string(value), "private-message") {
		t.Fatal("bad result")
	}
	for _, action := range []string{"update", "status"} {
		args := map[string]any{"action": action, "handle": result.Handle}
		if action == "update" {
			args["card"] = map[string]string{"text": "Updated"}
		}
		call.Arguments, _ = json.Marshal(args)
		call.ID = action
		if _, e = tool.Call(ctx, call); e != nil {
			t.Fatal(action, e)
		}
	}
	if send.calls != 2 {
		t.Fatal("unexpected replay")
	}
	for _, args := range []string{`{"action":"send","chat_id":"other","card":{"text":"x"}}`, `{"action":"send","card":{"text":"x","buttons":[{"text":"bad","url":"file:///secrets"}]}}`, `{"action":"update","handle":"raw-message-id","card":{"text":"x"}}`} {
		if _, e = tool.Call(ctx, port.ToolCall{ID: "bad", Arguments: json.RawMessage(args)}); e == nil {
			t.Fatal("bad selectors/URL admitted")
		}
	}
	in.Task.Request.Origin.Actor = "other"
	if len(source.Bind(in)) != 0 {
		t.Fatal("cross-origin bound")
	}
	in.Task = task
	in.Task.Request.Parent = "child"
	if len(source.Bind(in)) != 0 {
		t.Fatal("child inherited tool")
	}
	r, _ := http.NewRequest("POST", server.URL+"/v1/conversation/cards", strings.NewReader(`{}`))
	resp, e := http.DefaultClient.Do(r)
	if e != nil {
		t.Fatal(e)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatal("missing auth admitted")
	}
}
func TestCardClientNeverFollowsRedirectOrRetriesMutation(t *testing.T) {
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Location", "/other")
		w.WriteHeader(307)
	}))
	defer srv.Close()
	c, e := api.NewClient(srv.URL, strings.Repeat("t", 32), true)
	if e != nil {
		t.Fatal(e)
	}
	op := p.CardOperation{Version: p.CardVersion, ID: p.Key("send"), Parent: "task", Attempt: "attempt", Origin: p.Origin{Frontend: "f", Platform: "p", App: "a", Tenant: "t", Kind: "p2p", Chat: "c", Actor: "u"}, Action: "send", Card: &p.CardContent{Text: "text"}}
	if _, e = c.Operation(context.Background(), op); e == nil || requests != 1 {
		t.Fatal("redirect/replay")
	}
}
