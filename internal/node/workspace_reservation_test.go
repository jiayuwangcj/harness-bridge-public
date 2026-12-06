package node

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestLocalReservationRetainsUnknownParentProtectionAfterRestart(t *testing.T) {
	db, err := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "node.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	j, err := NewJournal(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	n := p.Node{Workspaces: []p.Workspace{{ID: "tree", Path: "/srv/projects", Resource: "host-tree", Recursive: true}}}
	makeTask := func(path string) p.Task {
		id := p.ChildWorkspace("tree", path)
		w, ok := n.Workspace(id, path)
		if !ok {
			t.Fatal("missing workspace")
		}
		return p.Task{ID: p.ID(), Attempt: p.ID(), Request: p.Request{Workspace: id, WorkspacePath: path, Input: json.RawMessage(`{}`)}, Claims: n.WorkspaceClaims(w)}
	}
	parent := makeTask("/srv/projects/project")
	child := makeTask("/srv/projects/project/child")
	sibling := makeTask("/srv/projects/other")
	capacities := map[string]int64{}
	for _, task := range []p.Task{parent, child, sibling} {
		for _, claim := range task.Claims {
			capacities[claim.ID] = 1
		}
	}
	fresh, err := j.acceptReserved(t.Context(), parent, capacities, &n)
	if err != nil || !fresh {
		t.Fatal("parent not accepted", err)
	}
	if err = j.Append(t.Context(), parent.ID, p.Running, nil); err != nil {
		t.Fatal(err)
	}
	j, err = NewJournal(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = j.acceptReserved(t.Context(), child, capacities, &n); !errors.Is(err, p.ErrConflict) {
		t.Fatal("unknown parent protection lost", err)
	}
	if fresh, err = j.acceptReserved(t.Context(), sibling, capacities, &n); err != nil || !fresh {
		t.Fatal("independent directory blocked", err)
	}
	if err = j.Append(t.Context(), parent.ID, p.Succeeded, &p.Result{}); err != nil {
		t.Fatal(err)
	}
	if fresh, err = j.acceptReserved(t.Context(), child, capacities, &n); err != nil || !fresh {
		t.Fatal("terminal proof did not release parent", err)
	}
}
