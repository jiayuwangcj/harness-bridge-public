package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/direct"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func TestStandaloneExecutesFiveIndependentDirectories(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	root := t.TempDir()
	started := make(chan string, 6)
	release := make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(release) }) }
	defer finish()
	implementation := &provider{id: "compute", capability: "test.compute.v1", kind: "agent", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
		if in.Workspace != in.Task.Request.WorkspacePath {
			t.Error("directory cwd changed")
		}
		started <- in.Workspace
		select {
		case <-release:
			return p.Result{Output: json.RawMessage(`{"text":"done"}`)}, nil
		case <-ctx.Done():
			return p.Result{}, ctx.Err()
		}
	}}
	providers := registry.New()
	check(t, providers.Register(implementation))
	journal, err := node.NewJournal(ctx, localDB(t))
	check(t, err)
	executor, err := node.NewExecutor(ctx, "worker", 5, providers, journal, []node.LocalWorkspace{{ID: "tree", Path: root, Resource: "host-tree", Recursive: true}}, nil, nil)
	check(t, err)
	store := localStore(t)
	stopped := make(chan error, 1)
	go func() { stopped <- (direct.Runner{Store: store, Executor: executor}).Run(ctx) }()
	t.Cleanup(func() { finish(); cancel(); check(t, <-stopped) })
	eventually(t, func() bool { nodes, err := store.Nodes(ctx); return err == nil && len(nodes) == 1 })
	var submitted []p.Task
	for i := range 6 {
		path := filepath.Join(root, string(rune('a'+i)))
		check(t, os.Mkdir(path, 0700))
		r := directoryRequest(executor.Node, string(rune('a'+i)))
		task, err := store.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, r)
		check(t, err)
		submitted = append(submitted, task)
	}
	seen := map[string]bool{}
	for range 5 {
		select {
		case path := <-started:
			seen[path] = true
		case <-time.After(5 * time.Second):
			t.Fatal("standalone worker serialized independent directories")
		}
	}
	if len(seen) != 5 {
		t.Fatal("native workspace identity reused")
	}
	select {
	case <-started:
		t.Fatal("sixth native invocation exceeded node capacity")
	case <-time.After(120 * time.Millisecond):
	}
	finish()
	for _, task := range submitted {
		eventually(t, func() bool {
			current, err := store.Get(ctx, task.ID)
			return err == nil && current.State == p.Succeeded
		})
	}
	if implementation.calls.Load() != 6 {
		t.Fatal("directory execution duplicated or lost")
	}
}
