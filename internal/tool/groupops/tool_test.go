package groupops

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	api "github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type gatewayFunc func(context.Context, p.GroupOperation) (p.GroupStatus, error)

func (f gatewayFunc) GroupOperation(ctx context.Context, o p.GroupOperation) (p.GroupStatus, error) {
	return f(ctx, o)
}

func TestToolHTTPIdentityLostGatewayResponseAndNewAgentRecovery(t *testing.T) {
	origin := p.Origin{Frontend: "managed-bot", Platform: "feishu", App: "app", Tenant: "tenant", Kind: "group", Chat: "chat", Actor: "actor"}
	task := p.Task{ID: "parent", Attempt: "attempt", Request: p.Request{Origin: origin}}
	calls := 0
	var original p.GroupOperation
	h, err := api.Handler(gatewayFunc(func(_ context.Context, o p.GroupOperation) (p.GroupStatus, error) {
		calls++
		if o.Origin != origin {
			t.Fatal("wrong bound origin")
		}
		if o.Action == "set" {
			original = o
			return p.GroupStatus{}, p.ErrUnavailable
		}
		if o.Action != "status" || o.Operation != original.ID || o.Parent == original.Parent {
			t.Fatal("not a fresh recovery")
		}
		return p.GroupStatus{Version: p.GroupVersion, Operation: original.ID, State: "succeeded", Field: &p.ConversationField{Name: "name", Value: "HA"}}, nil
	}), strings.Repeat("x", 40))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	token := filepath.Join(t.TempDir(), "token")
	if err = os.WriteFile(token, []byte(strings.Repeat("x", 40)), 0600); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(Config{Gateway: Gateway{Endpoint: server.URL, TokenFile: token, AllowInsecureHTTP: true}})
	s, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	tool := s.Bind(port.Invocation{Task: task})[0]
	result, err := tool.Call(t.Context(), port.ToolCall{ID: "name", Arguments: json.RawMessage(`{"action":"set","field":"name","value":"HA"}`)})
	if err != nil {
		t.Fatal(err)
	}
	var v p.GroupStatus
	if json.Unmarshal(result, &v) != nil || v.State != "unknown" || v.Operation != p.Key("group-tool", task.ID, task.Attempt, "name") {
		t.Fatal("unknown intent lost")
	}
	for _, args := range []string{`{"action":"set","field":"name","value":"HA","chat_id":"foreign"}`, `{"action":"create","value":"New","app":"foreign"}`, `{"action":"set","field":"arbitrary","value":"x"}`} {
		if _, err = tool.Call(t.Context(), port.ToolCall{ID: "bad", Arguments: json.RawMessage(args)}); !errors.Is(err, p.ErrInvalid) {
			t.Fatal("identity selector admitted")
		}
	}
	task.ID = "fresh-agent"
	task.Attempt = "fresh-attempt"
	fresh := s.Bind(port.Invocation{Task: task})[0]
	args, _ := json.Marshal(map[string]string{"action": "status", "operation": v.Operation})
	result, err = fresh.Call(t.Context(), port.ToolCall{ID: "recover", Arguments: args})
	if err != nil || !strings.Contains(string(result), "succeeded") || calls != 2 {
		t.Fatal("fresh recovery failed", err)
	}
	task.Request.Parent = "delegation"
	if len(s.Bind(port.Invocation{Task: task})) != 0 {
		t.Fatal("delegated group tool")
	}
	task.Request.Parent = ""
	task.Request.Origin.Platform = "other"
	if len(s.Bind(port.Invocation{Task: task})) != 0 {
		t.Fatal("other platform tool")
	}
}

func TestGatewayRejectsBearerAndRedirectReplay(t *testing.T) {
	calls := 0
	h, err := api.Handler(gatewayFunc(func(context.Context, p.GroupOperation) (p.GroupStatus, error) { calls++; return p.GroupStatus{}, nil }), strings.Repeat("x", 40))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	r, err := http.Post(server.URL+"/v1/conversation/groups", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != 403 || calls != 0 {
		t.Fatal("unauthenticated gateway")
	}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++ }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	c, err := api.NewClient(redirect.URL, strings.Repeat("x", 40), true)
	if err != nil {
		t.Fatal(err)
	}
	o := p.GroupOperation{Version: p.GroupVersion, ID: p.Key("create"), Parent: "parent", Attempt: "attempt", Origin: p.Origin{Frontend: "f", Platform: "feishu", App: "a", Tenant: "t", Kind: "p2p", Chat: "c", Actor: "u"}, Action: "create", Value: "Group"}
	if _, err = c.Operation(t.Context(), o); err == nil || calls != 0 {
		t.Fatal("redirect replayed mutation")
	}
}
