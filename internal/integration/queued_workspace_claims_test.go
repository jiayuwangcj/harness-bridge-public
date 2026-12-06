package integration_test

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestNodeRegistrationRefreshesOnlyQueuedWorkspaceGuards(t *testing.T) {
	ctx := t.Context()
	db := localDB(t)
	store, err := sqlstore.New(ctx, db)
	check(t, err)
	root := t.TempDir()
	n := descriptor("worker")
	n.Workspaces = []p.Workspace{{ID: "primary", Path: filepath.Join(root, "project"), Resource: "project"}, {ID: "tree", Path: root, Resource: "whole-tree"}}
	registered, err := store.Register(ctx, n)
	check(t, err)
	r := request("frontend", n.ID, "compute", "test.compute.v1")
	r.WorkspacePath = n.Workspaces[0].Path
	r.Session = "first-session"
	first, err := store.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, r)
	check(t, err)
	r.RequestID, r.Session = p.ID(), "second-session"
	second, err := store.Submit(ctx, p.Principal{ID: "frontend", Role: "frontend"}, r)
	check(t, err)
	n.Workspaces[1].Recursive = true
	// A legacy queue held an exclusive ancestor claim for every project.
	// Registration removes that obsolete serialization without resubmission.
	for _, original := range []*p.Task{&first, &second} {
		original.Claims = append(original.Claims, p.Resource{ID: "hb:workspace:" + p.Key("whole-tree"), Units: 1})
		raw, err := json.Marshal(original)
		check(t, err)
		_, err = db.ExecContext(ctx, "UPDATE hb_tasks SET data=$1 WHERE id=$2", string(raw), original.ID)
		check(t, err)
	}
	registered, err = store.Register(ctx, n)
	check(t, err)
	for _, original := range []p.Task{first, second} {
		updated, err := store.Get(ctx, original.ID)
		check(t, err)
		if updated.ID != original.ID || updated.Attempt != original.Attempt || p.Fingerprint(updated.Request) != p.Fingerprint(original.Request) || updated.State != p.Queued || updated.Sequence != original.Sequence || len(updated.Claims) != len(original.Claims)-1 {
			t.Fatal("workspace update replaced execution intent or kept obsolete ancestor guard")
		}
	}
	// A lost registration response can be recovered by registration again;
	// it neither duplicates claims nor creates/replays the original tasks.
	registered, err = store.Register(ctx, n)
	check(t, err)
	claimed, err := store.Claim(ctx, n.ID, registered.Epoch)
	check(t, err)
	if claimed == nil || claimed.ID != first.ID || len(claimed.Claims) != len(first.Claims)-1 {
		t.Fatal("old queue still has stale workspace guards")
	}
	next, err := store.Claim(ctx, n.ID, registered.Epoch)
	check(t, err)
	if next != nil {
		t.Fatal("sibling task bypassed the new shared parent lock")
	}
	before, _ := json.Marshal(claimed)
	n.Workspaces[1].Recursive = false
	if _, err = store.Register(ctx, n); !errors.Is(err, p.ErrConflict) {
		t.Fatal("active attempt was replanned", err)
	}
	after, err := store.Get(ctx, claimed.ID)
	check(t, err)
	raw, _ := json.Marshal(after)
	if string(raw) != string(before) {
		t.Fatal("active attempt changed after rejected registration")
	}
}
