package integration_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func directoryNode(id, path, resource string, slots int64) p.Node {
	n := descriptor(id)
	n.Slots = slots
	n.Workspaces = []p.Workspace{{ID: "tree", Path: path, Resource: resource, Recursive: true}}
	return n
}

func directoryRequest(n p.Node, relative string) p.Request {
	r := request("frontend", n.ID, "compute", "test.compute.v1")
	r.WorkspacePath = n.Workspaces[0].Path
	r.Workspace = "tree"
	if relative != "" {
		r.WorkspacePath += "/" + relative
		r.Workspace = p.ChildWorkspace("tree", r.WorkspacePath)
	}
	r.Session = "session-" + p.Key(r.WorkspacePath)
	return r
}

func TestDirectoryConcurrencySQLite(t *testing.T)     { directoryConcurrency(t, localStore) }
func TestDirectoryConcurrencyPostgreSQL(t *testing.T) { directoryConcurrency(t, postgresStore) }

func directoryConcurrency(t *testing.T, newStore func(*testing.T) *sqlstore.Store) {
	t.Run("FiveDirectoriesAndSixthWaits", func(t *testing.T) {
		s := newStore(t)
		ctx := t.Context()
		n := directoryNode("worker", "/srv/projects", "host-tree", 1)
		_, err := s.Register(ctx, n)
		check(t, err)
		n.Slots = 5
		n, err = s.Register(ctx, n)
		check(t, err) // Existing idle deployment can resize.
		for i := range 6 {
			_, err = s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(n, fmt.Sprintf("project-%d", i)))
			check(t, err)
		}
		var mu sync.Mutex
		var claimed []p.Task
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				task, err := s.Claim(ctx, n.ID, n.Epoch)
				if err != nil {
					t.Error(err)
					return
				}
				if task != nil {
					mu.Lock()
					claimed = append(claimed, *task)
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		if len(claimed) != 5 {
			t.Fatalf("claimed %d directories, want 5", len(claimed))
		}
		changed := n
		changed.Slots = 6
		if _, err = s.Register(ctx, changed); !errors.Is(err, p.ErrConflict) {
			t.Fatal("resized a busy execution node", err)
		}
		first := claimed[0]
		check(t, s.Record(ctx, n.ID, n.Epoch, p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 1, State: p.Unknown}))
		more, err := s.Claim(ctx, n.ID, n.Epoch)
		check(t, err)
		if more != nil {
			t.Fatal("unknown execution released its slot")
		}
		check(t, s.Record(ctx, n.ID, n.Epoch, p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 2, State: p.Succeeded, Result: &p.Result{}}))
		more, err = s.Claim(ctx, n.ID, n.Epoch)
		check(t, err)
		if more == nil {
			t.Fatal("sixth directory did not start after terminal proof")
		}
	})
	t.Run("QueuedBudgetRefreshPreservesOriginalRequests", func(t *testing.T) {
		s := newStore(t)
		ctx := t.Context()
		n := directoryNode("worker", "/srv/projects", "host-tree", 1)
		_, err := s.Register(ctx, n)
		check(t, err)
		var original []p.Task
		for i := range 6 {
			task, err := s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(n, fmt.Sprintf("project-%d", i)))
			check(t, err)
			original = append(original, task)
		}
		n.Slots = 5
		n.Pools = []p.Pool{{ID: "shared-account", Capacity: 5}}
		n.Providers[0].Capabilities[0].Resources = []p.Resource{{ID: "shared-account", Units: 1}}
		n, err = s.Register(ctx, n)
		check(t, err)
		for _, old := range original {
			task, err := s.Get(ctx, old.ID)
			check(t, err)
			if task.Attempt != old.Attempt || p.Fingerprint(task.Request) != p.Fingerprint(old.Request) || task.State != p.Queued || task.Sequence != 0 {
				t.Fatal("queued request/attempt changed")
			}
			found := false
			for _, claim := range task.Claims {
				if claim.ID == "shared-account" && claim.Units == 1 {
					found = true
				}
			}
			if !found {
				t.Fatal("queued work bypasses new account concurrency guard")
			}
		}
		// Registration again is the recovery for a lost registration response.
		n, err = s.Register(ctx, n)
		check(t, err)
		count := 0
		for range 6 {
			task, err := s.Claim(ctx, n.ID, n.Epoch)
			check(t, err)
			if task != nil {
				count++
			}
		}
		if count != 5 {
			t.Fatal("queued budget refresh admitted incorrect concurrency", count)
		}
	})
	t.Run("SameDirectoryParentsAndSharedMounts", func(t *testing.T) {
		s := newStore(t)
		ctx := t.Context()
		a, err := s.Register(ctx, directoryNode("first", "/host/projects", "shared-tree", 5))
		check(t, err)
		b, err := s.Register(ctx, directoryNode("second", "/container/projects", "shared-tree", 5))
		check(t, err)
		first, err := s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(a, "project/a"))
		check(t, err)
		task, err := s.Claim(ctx, a.ID, a.Epoch)
		check(t, err)
		if task == nil || task.ID != first.ID {
			t.Fatal("first directory not dispatched")
		}
		for _, relative := range []string{"project/a", "project", ""} {
			_, err = s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(b, relative))
			check(t, err)
		}
		task, err = s.Claim(ctx, b.ID, b.Epoch)
		check(t, err)
		if task != nil {
			t.Fatal("same directory or ancestor bypassed active worker")
		}
		check(t, s.Record(ctx, a.ID, a.Epoch, p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 1, State: p.Unknown}))
		sibling, err := s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(b, "project/b"))
		check(t, err)
		task, err = s.Claim(ctx, b.ID, b.Epoch)
		check(t, err)
		if task == nil || task.ID != sibling.ID {
			t.Fatal("waiting parent/unknown sibling serialized an independent directory")
		}
		check(t, s.Record(ctx, a.ID, a.Epoch, p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 2, State: p.Succeeded, Result: &p.Result{}}))
		task, err = s.Claim(ctx, b.ID, b.Epoch)
		check(t, err)
		if task == nil || task.Request.WorkspacePath != "/container/projects/project/a" {
			t.Fatal("same-directory waiter not released")
		}
	})
	t.Run("SharedAccountCapsTwoNodesAtFive", func(t *testing.T) {
		s := newStore(t)
		ctx := t.Context()
		nodes := []p.Node{}
		for i := range 2 {
			n := directoryNode(fmt.Sprintf("worker-%d", i), "/srv/projects", fmt.Sprintf("host-%d", i), 5)
			n.Pools = []p.Pool{{ID: "shared-account", Capacity: 5}}
			n.Providers[0].Capabilities[0].Resources = []p.Resource{{ID: "shared-account", Units: 1}}
			n, err := s.Register(ctx, n)
			check(t, err)
			nodes = append(nodes, n)
			for j := range 3 {
				_, err = s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(n, fmt.Sprintf("project-%d", j)))
				check(t, err)
			}
		}
		count := 0
		for range 4 {
			for _, n := range nodes {
				task, err := s.Claim(ctx, n.ID, n.Epoch)
				check(t, err)
				if task != nil {
					count++
				}
			}
		}
		if count != 5 {
			t.Fatalf("shared account admitted %d tasks", count)
		}
	})
	t.Run("DelegationRejectsAncestorWorkspaceDeadlock", func(t *testing.T) {
		s := newStore(t)
		ctx := t.Context()
		n, err := s.Register(ctx, directoryNode("worker", "/srv/projects", "host-tree", 5))
		check(t, err)
		parent, err := s.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, directoryRequest(n, "project"))
		check(t, err)
		task, err := s.Claim(ctx, n.ID, n.Epoch)
		check(t, err)
		if task == nil {
			t.Fatal("parent not dispatched")
		}
		r := directoryRequest(n, "project/child")
		r.Parent = parent.ID
		if _, err = s.Submit(ctx, p.Principal{ID: n.ID, Role: "node"}, r); !errors.Is(err, p.ErrConflict) {
			t.Fatal("delegation accepted a child waiting on its own parent", err)
		}
	})
}
