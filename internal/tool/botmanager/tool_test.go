package botmanager

import (
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHostBoundManagementTool(t *testing.T) {
	origin := p.Origin{Frontend: "front-synthetic", Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "p2p", Chat: "chat-synthetic", Actor: "user-synthetic"}
	token := strings.Repeat("s", 40)
	path := filepath.Join(t.TempDir(), "token")
	if os.WriteFile(path, []byte(token), 0600) != nil {
		t.Fatal("write")
	}
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer "+token {
			t.Error("wrong service credential")
		}
		var op p.BotOperation
		if json.NewDecoder(r.Body).Decode(&op) != nil || op.Origin != origin || op.Parent != "task-synthetic" || op.Attempt != "attempt-synthetic" || op.Action != "begin" {
			t.Error("lost host binding")
		}
		w.Write([]byte(`{"version":"hb.bot-management.v1","bots":[{"alias":"research","state":"awaiting_authorization"}]}`))
	}))
	defer server.Close()
	c := Config{Endpoint: server.URL, TokenFile: path, AllowInsecureHTTP: true, Origins: []p.Origin{origin}}
	raw, _ := json.Marshal(c)
	source, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	in := port.Invocation{Task: p.Task{ID: "task-synthetic", Attempt: "attempt-synthetic", Request: p.Request{Origin: origin}}}
	tools := source.Bind(in)
	if len(tools) != 1 || tools[0].Definition().Name != "botfather" {
		t.Fatal("missing tool")
	}
	for _, mutate := range []func(*p.Origin){func(o *p.Origin) { o.Frontend = "other" }, func(o *p.Origin) { o.Platform = "other" }, func(o *p.Origin) { o.App = "other" }, func(o *p.Origin) { o.Tenant = "other" }, func(o *p.Origin) { o.Kind = "group" }, func(o *p.Origin) { o.Chat = "other" }, func(o *p.Origin) { o.Thread = "other" }, func(o *p.Origin) { o.Actor = "other" }} {
		other := in
		mutate(&other.Task.Request.Origin)
		if len(source.Bind(other)) != 0 {
			t.Fatal("management permission crossed origin")
		}
	}
	child := in
	child.Task.Request.Parent = "another-task"
	if len(source.Bind(child)) != 0 {
		t.Fatal("child inherited create permission")
	}
	for _, args := range []string{`{"action":"begin","alias":"research","origin":{}}`, `{"action":"begin","alias":"research","endpoint":"http://evil.invalid"}`, `{"action":"begin","alias":"../path"}`, `{"action":"delete","alias":"research"}`, `{"action":"begin"}`, `{"action":"status"} {}`} {
		if _, err := tools[0].Call(context.Background(), port.ToolCall{Arguments: json.RawMessage(args)}); err == nil {
			t.Fatal("accepted untrusted argument")
		}
	}
	if calls != 0 {
		t.Fatal("invalid arguments reached service")
	}
	result, err := tools[0].Call(context.Background(), port.ToolCall{Arguments: json.RawMessage(`{"action":"begin","alias":"research"}`)})
	if err != nil || !strings.Contains(string(result), "awaiting_authorization") || strings.Contains(string(result), token) || calls != 1 {
		t.Fatal("bound call", err)
	}
}
