package protocol

import (
	"path/filepath"
	"strings"
)

// ChildWorkspace assigns each canonical directory its own bounded session key.
func ChildWorkspace(root, path string) string { return "dir-" + Key(root, path)[:60] }

func WorkspaceAuthorized(root, id, path string) bool {
	return root == id || path != "" && ChildWorkspace(root, path) == id
}

// WithinWorkspace checks path components, not string prefixes. The execution
// node additionally verifies the filesystem and rejects symlink substitutions.
func WithinWorkspace(root, path string) bool {
	if !filepath.IsAbs(root) || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !filepath.IsAbs(rel) && (len(rel) < 3 || rel[:3] != "../")
}

func (n Node) Workspace(id, path string) (Workspace, bool) {
	for _, w := range n.Workspaces {
		if w.ID == id {
			if path != "" && w.Path != "" && path != w.Path {
				return Workspace{}, false
			}
			return w, true
		}
	}
	for _, w := range n.Workspaces {
		if w.Recursive && WorkspaceAuthorized(w.ID, id, path) && WithinWorkspace(w.Path, path) {
			w.ID, w.Path = id, path
			return w, true
		}
	}
	return Workspace{}, false
}

// Each selected directory has an exclusive claim. Recursive roots authorize
// discovery, but must not serialize unrelated child directories. Ancestor
// conflicts are checked separately using WorkspaceGuards in the scheduler.
func (n Node) WorkspaceClaims(w Workspace) []Resource {
	resource := w.Resource
	if w.Path != "" {
		for _, configured := range n.Workspaces {
			if configured.Path == w.Path {
				return []Resource{{ID: "hb:workspace:" + Key(configured.Resource), Units: 1}}
			}
		}
		for _, root := range n.Workspaces {
			if root.Recursive && root.Resource == w.Resource && WithinWorkspace(root.Path, w.Path) {
				rel, _ := filepath.Rel(root.Path, w.Path)
				resource = Key("directory", root.Resource, filepath.ToSlash(rel))
				break
			}
		}
	}
	return []Resource{{ID: "hb:workspace:" + Key(resource), Units: 1}}
}

// WorkspaceGuard describes access relative to an administrator-configured
// physical resource. Paths alone never imply two workers share a filesystem;
// matching resources do, including when workers use different mount paths.
type WorkspaceGuard struct {
	Resource string
	Path     string
}

func (n Node) WorkspaceGuards(w Workspace) []WorkspaceGuard {
	if w.Path == "" {
		return []WorkspaceGuard{{Resource: w.Resource, Path: "."}}
	}
	var guards []WorkspaceGuard
	for _, configured := range n.Workspaces {
		if WithinWorkspace(configured.Path, w.Path) {
			rel, _ := filepath.Rel(configured.Path, w.Path)
			guards = append(guards, WorkspaceGuard{Resource: configured.Resource, Path: filepath.ToSlash(rel)})
		} else if WithinWorkspace(w.Path, configured.Path) {
			// Selecting a parent covers all configured resources beneath it.
			guards = append(guards, WorkspaceGuard{Resource: configured.Resource, Path: "."})
		}
	}
	return guards
}

func WorkspaceGuardsOverlap(a, b []WorkspaceGuard) bool {
	for _, left := range a {
		for _, right := range b {
			if left.Resource == right.Resource && (left.Path == "." || right.Path == "." || left.Path == right.Path || strings.HasPrefix(left.Path, right.Path+"/") || strings.HasPrefix(right.Path, left.Path+"/")) {
				return true
			}
		}
	}
	return false
}
