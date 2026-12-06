package protocol

import "testing"

func TestRecursiveWorkspaceScopeAndSharedClaims(t *testing.T) {
	root := Workspace{ID: "root", Path: "/srv/workspace", Resource: "root-tree", Recursive: true}
	exact := Workspace{ID: "project", Path: "/srv/workspace/github/project", Resource: "project-tree"}
	n := Node{Workspaces: []Workspace{root, exact}}
	path := exact.Path + "/src"
	id := ChildWorkspace(root.ID, path)
	if !ValidPeerID(id) || id == ChildWorkspace(root.ID, exact.Path) {
		t.Fatal("directory identities collide or cannot be bound")
	}
	for _, candidate := range []string{path, "/srv/workspace-new/other", "/srv/workspace/../outside", "/outside"} {
		_, ok := n.Workspace(ChildWorkspace(root.ID, candidate), candidate)
		if ok != (candidate == path) {
			t.Fatalf("incorrect path scope: %s: %v", candidate, ok)
		}
	}
	if _, ok := n.Workspace(id, exact.Path); ok {
		t.Fatal("identity accepted for another directory")
	}
	root.Recursive = false
	if _, ok := (Node{Workspaces: []Workspace{root}}).Workspace(id, path); ok {
		t.Fatal("exact grant expanded to recursive node workspace")
	}
	claims := n.WorkspaceClaims(exact)
	if len(claims) != 1 || claims[0].ID != "hb:workspace:"+Key("project-tree") {
		t.Fatal("explicit project serialized by recursive root", claims)
	}
	child, _ := n.Workspace(id, path)
	if len(n.WorkspaceClaims(child)) != 1 {
		t.Fatal("root claims duplicated")
	}
}

func TestWorkspaceHierarchyProtectsParentsWithoutSerializingSiblings(t *testing.T) {
	n := Node{Workspaces: []Workspace{{ID: "tree", Path: "/srv/workspace", Resource: "host-tree", Recursive: true}, {ID: "project", Path: "/srv/workspace/project", Resource: "shared-project"}}}
	resolve := func(path string) Workspace {
		w, ok := n.Workspace(ChildWorkspace("tree", path), path)
		if !ok {
			t.Fatal("missing child")
		}
		return w
	}
	a, b, parent := resolve("/srv/workspace/project/a"), resolve("/srv/workspace/project/b"), resolve("/srv/workspace/project")
	if WorkspaceGuardsOverlap(n.WorkspaceGuards(a), n.WorkspaceGuards(b)) || n.WorkspaceClaims(a)[0].ID == n.WorkspaceClaims(b)[0].ID {
		t.Fatal("sibling directories serialized")
	}
	if !WorkspaceGuardsOverlap(n.WorkspaceGuards(a), n.WorkspaceGuards(parent)) {
		t.Fatal("parent/child overlap unprotected")
	}
	if n.WorkspaceClaims(parent)[0].ID != n.WorkspaceClaims(n.Workspaces[1])[0].ID {
		t.Fatal("dynamic alias bypasses exact directory claim")
	}
	other := Node{Workspaces: []Workspace{{ID: "project", Path: "/different/mount", Resource: "shared-project"}}}
	if !WorkspaceGuardsOverlap(n.WorkspaceGuards(a), other.WorkspaceGuards(other.Workspaces[0])) {
		t.Fatal("shared resource lost across mount paths")
	}
	other.Workspaces[0].Resource = "independent-copy"
	if WorkspaceGuardsOverlap(n.WorkspaceGuards(a), other.WorkspaceGuards(other.Workspaces[0])) {
		t.Fatal("independent hosts inferred from paths")
	}
	prefix := resolve("/srv/workspace/project-ab")
	if WorkspaceGuardsOverlap(n.WorkspaceGuards(parent), n.WorkspaceGuards(prefix)) {
		t.Fatal("path prefix confused with descendant")
	}
}
