package authorization

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	auth "github.com/jiayuwangcj/harness-bridge-public/internal/authorization"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestBoundAuthorizationToolPublishesOnlyOperationReceipt(t *testing.T) {
	scope := auth.Scope{Origin: p.Origin{Frontend: "fixture", Platform: "feishu", App: "test", Tenant: "tenant", Kind: "group", Chat: "group", Actor: "owner"}, Workspace: "demo", Path: "/work/demo", Node: "worker-example"}
	path := filepath.Join(t.TempDir(), "auth.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	id := p.Key("fixture-operation")
	var calls atomic.Int32
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req auth.Request
		if r.URL.Path != "/authorization" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Task != "parent" || req.Attempt != "parent-attempt" || req.Operation != "sudo-check" {
			t.Error("tool caller could replace host task scope")
		}
		json.NewEncoder(w).Encode(auth.Receipt{ID: id, Operation: "sudo-check", State: "waiting"})
	})}
	go server.Serve(listener)
	t.Cleanup(func() { _ = server.Close() })
	config, _ := json.Marshal(map[string]any{"scope": scope, "socket": path})
	source, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	var notices []p.Result
	in := port.Invocation{
		Task:      p.Task{ID: "parent", Attempt: "parent-attempt", Request: p.Request{Origin: scope.Origin, Workspace: scope.Workspace, WorkspacePath: scope.Path, Target: p.Target{Node: scope.Node}, Session: "session"}},
		Workspace: scope.Path,
		Observe: func(r p.Result) error {
			notices = append(notices, r)
			return nil
		},
	}
	tools := source.Bind(in)
	if len(tools) != 1 {
		t.Fatal("authorized task is missing its tool")
	}
	if _, err := tools[0].Call(context.Background(), port.ToolCall{Arguments: json.RawMessage(`{"action":"start","operation":"sudo-check","password":"fixture-value"}`)}); !errors.Is(err, p.ErrInvalid) || calls.Load() != 0 {
		t.Fatal("tool accepted a password", err)
	}
	result, err := tools[0].Call(context.Background(), port.ToolCall{Arguments: json.RawMessage(`{"action":"start","operation":"sudo-check"}`)})
	if err != nil || !strings.Contains(string(result), id) || len(notices) != 1 || notices[0].Progress != id || notices[0].Phase != "authorization_required" || notices[0].OutputSource != "system" {
		t.Fatalf("missing bounded authorization notice: %s/%v", result, err)
	}
	in.Task.Request.Origin.Thread = "different"
	if len(source.Bind(in)) != 0 {
		t.Fatal("another conversation received authorization tool")
	}
}
