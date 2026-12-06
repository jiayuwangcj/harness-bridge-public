package integration_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/nodelink"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

// Process liveness alone cannot prove an agent is reachable: registration and
// management must carry the same workspace metadata across the real socket.
func TestRecursiveWorkersRemainDiscoverableAcrossNodeLinkReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	root := t.TempDir()
	project := filepath.Join(root, "project")
	check(t, os.Mkdir(project, 0700))
	store := localStore(t)
	tokens := coordinator.Tokens{{ID: "frontend", Role: "frontend", Token: strings.Repeat("front", 8)}}
	acl := coordinator.ACL{}
	workers := map[string]*node.Executor{}
	implementations := []*provider{}
	for _, id := range []string{"worker-a", "worker-b"} {
		tokens = append(tokens, coordinator.Credential{ID: id, Role: "node", Token: strings.Repeat(id, 8)})
		implementation := &provider{id: id, capability: "agent.test.v1", kind: "agent"}
		implementations = append(implementations, implementation)
		providers := registry.New()
		check(t, providers.Register(implementation))
		journal, err := node.NewJournal(ctx, localDB(t))
		check(t, err)
		executor, err := node.NewExecutor(ctx, id, 1, providers, journal, []node.LocalWorkspace{{ID: "root", Path: root, Resource: "shared-tree", Recursive: true}}, nil, nil)
		check(t, err)
		workers[id] = executor
		target := p.Target{Node: id, Provider: id, Capability: implementation.capability}
		acl = append(acl, coordinator.Grant{Subject: "frontend", Origin: origin("frontend"), Target: target, Workspace: "root", Session: p.ChoiceSession("base", target)})
	}
	hub := &nodelink.Hub{Store: store, Auth: tokens}
	service := &coordinator.Service{Store: store, Policy: acl}
	mux := (&httpapi.API{Service: service, Auth: tokens, Manager: hub}).Handler()
	mux.Handle("GET /v1/nodes/connect", hub)
	server := httptest.NewServer(mux)
	var wg sync.WaitGroup
	var connections atomic.Int32
	for id, executor := range workers {
		connector := &nodelink.Connector{URL: "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/nodes/connect", Token: strings.Repeat(id, 8), Executor: executor, OnConnection: func(connected bool) {
			if connected {
				connections.Add(1)
			}
		}}
		wg.Go(func() {
			if err := connector.Run(ctx); err != nil {
				t.Errorf("connector: %v", err)
			}
		})
	}
	t.Cleanup(func() { cancel(); wg.Wait(); server.Close() })
	eventually(t, func() bool { return connections.Load() == 2 })
	inspect := func() bool {
		front, err := client.New(server.URL, strings.Repeat("front", 8))
		if err != nil {
			return false
		}
		for _, grant := range acl {
			op := p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: grant.Origin, Target: grant.Target, Workspace: p.ChildWorkspace("root", project), WorkspacePath: project, Session: p.WorkspaceSession(grant.Session, p.ChildWorkspace("root", project)), Action: "workspaces", Arguments: json.RawMessage(`{}`)}
			result, err := front.Manage(ctx, op, "")
			if err != nil {
				return false
			}
			var info struct {
				Path, Resource string
				Recursive      bool
			}
			if json.Unmarshal(result.Data, &info) != nil || info.Path != project || info.Resource != "shared-tree" || !info.Recursive {
				return false
			}
		}
		return true
	}
	eventually(t, inspect)
	hub.Disconnect("worker-b")
	eventually(t, func() bool { return connections.Load() >= 3 })
	eventually(t, inspect)
	for _, implementation := range implementations {
		if implementation.calls.Load() != 0 {
			t.Fatal("agent discovery or reconnect executed a model task")
		}
	}
}
