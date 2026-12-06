package node

import (
	"os"
	"path/filepath"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestRecursiveWorkspaceFilesystemBoundaryAndUniqueDiscovery(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	project := filepath.Join(root, "github", "project")
	if err := os.MkdirAll(project, 0700); err != nil {
		t.Fatal(err)
	}
	w := LocalWorkspace{ID: "root", Path: root, Resource: "tree", Recursive: true}
	e := &Executor{Node: p.Node{Workspaces: []p.Workspace{{ID: w.ID, Path: w.Path, Resource: w.Resource, Recursive: true}}}}
	found, err := e.resolveWorkspaceArgument(t.Context(), w, "project")
	if err != nil || found.Path != project {
		t.Fatalf("cannot discover project: %v %v", found, err)
	}
	// A new directory is authorized without changing config or restarting.
	nested := filepath.Join(project, "new-child")
	if err = os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err = e.resolveWorkspace(p.ChildWorkspace(w.ID, nested), nested); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	escape := filepath.Join(root, "escape")
	if _, err = e.resolveWorkspace(p.ChildWorkspace(w.ID, escape), escape); err == nil {
		t.Fatal("symlink escape accepted")
	}
	if _, err = e.resolveWorkspace(p.ChildWorkspace(w.ID, outside), outside); err == nil {
		t.Fatal("outside root accepted")
	}
	if err = os.MkdirAll(filepath.Join(root, "another", "project"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err = e.resolveWorkspaceArgument(t.Context(), w, "project"); err == nil {
		t.Fatal("ambiguous basename silently selected")
	}
	// The same canonical path remains resolvable after a new Executor/restart.
	fresh := &Executor{Node: e.Node}
	if _, err = fresh.resolveWorkspace(found.ID, found.Path); err != nil {
		t.Fatal(err)
	}
	// Replacing a configured root must invalidate all descendants.
	moved := root + "-moved"
	if err = os.Rename(root, moved); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(moved) })
	if err = os.Symlink(moved, root); err != nil {
		t.Fatal(err)
	}
	if _, err = fresh.resolveWorkspace(found.ID, found.Path); err == nil {
		t.Fatal("replaced root accepted")
	}
}
