package integration_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/direct"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func TestRecursiveWorkspaceAdmissionExecutionAndFreshManagement(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	root := t.TempDir()
	project := filepath.Join(root, "github", "project")
	check(t, os.MkdirAll(project, 0700))
	providers := registry.New()
	implementation := &provider{id: "custom", capability: "agent.custom.v1", kind: "agent", run: func(_ context.Context, in port.Invocation) (p.Result, error) {
		if in.Workspace != in.Task.Request.WorkspacePath {
			t.Error("provider cwd differs from selected child")
		}
		err := os.WriteFile(filepath.Join(in.Workspace, "result.txt"), []byte("completed once"), 0600)
		return p.Result{Output: json.RawMessage(`{"text":"done"}`)}, err
	}}
	check(t, providers.Register(implementation))
	journal, err := node.NewJournal(ctx, localDB(t))
	check(t, err)
	executor, err := node.NewExecutor(ctx, "standalone", 2, providers, journal, []node.LocalWorkspace{{ID: "root", Path: root, Resource: "whole-tree", Recursive: true}, {ID: "explicit", Path: project, Resource: "existing-project"}}, nil, nil)
	check(t, err)
	store := localStore(t)
	done := make(chan error, 1)
	go func() { done <- (direct.Runner{Store: store, Executor: executor}).Run(ctx) }()
	t.Cleanup(func() { cancel(); check(t, <-done) })
	r := request("local", "standalone", implementation.id, implementation.capability)
	r.Workspace = "root"
	r.Session = "base"
	service := &coordinator.Service{Store: store, Policy: coordinator.ACL{{Subject: "local", Origin: r.Origin, Target: r.Target, Workspace: "root", Session: "base"}}}
	token := strings.Repeat("recursive-test", 4)
	server := httptest.NewServer((&httpapi.API{Service: service, Auth: coordinator.Tokens{{ID: "local", Role: "frontend", Token: token}}, Manager: executor}).Handler())
	defer server.Close()
	c, err := client.New(server.URL, token)
	check(t, err)
	eventually(t, func() bool { ns, e := store.Nodes(ctx); return e == nil && len(ns) == 1 })
	resolve := p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "workspaces", Arguments: json.RawMessage(`{"resolve":"project"}`)}
	out, err := c.Manage(ctx, resolve, "")
	check(t, err)
	var selected struct {
		Workspace string `json:"workspace"`
		Path      string `json:"path"`
	}
	check(t, json.Unmarshal(out.Data, &selected))
	if selected.Path != project || selected.Workspace != p.ChildWorkspace("root", project) || implementation.calls.Load() != 0 {
		t.Fatal("discovery performed inference or returned wrong identity")
	}
	r.Workspace = selected.Workspace
	r.WorkspacePath = selected.Path
	r.Session = p.WorkspaceSession("base", r.Workspace)
	task, err := c.Submit(ctx, r)
	check(t, err)
	if len(task.Claims) != 3 {
		t.Fatal("incorrect root/session/node claims", task.Claims)
	}
	task = terminal(t, c, task.ID)
	if task.State != p.Succeeded || implementation.calls.Load() != 1 {
		t.Fatal("child execution failed or repeated", task)
	}
	// A fresh client can inspect the same child; a different path cannot reuse
	// the child's identity and session. Neither operation submits inference.
	fresh, err := client.New(server.URL, token)
	check(t, err)
	op := p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, WorkspacePath: r.WorkspacePath, Session: r.Session, Action: "workspaces", Arguments: json.RawMessage(`{}`)}
	out, err = fresh.Manage(ctx, op, "")
	check(t, err)
	check(t, json.Unmarshal(out.Data, &selected))
	if selected.Path != project {
		t.Fatal("management lost the selected child")
	}
	op.WorkspacePath = root
	if _, err = fresh.Manage(ctx, op, ""); err == nil {
		t.Fatal("cross-directory management accepted")
	}
	r.RequestID = p.ID()
	r.WorkspacePath = root
	if _, err = c.Submit(ctx, r); err == nil {
		t.Fatal("cross-directory submission accepted")
	}
	if implementation.calls.Load() != 1 {
		t.Fatal("read/reject replayed original work")
	}
}
