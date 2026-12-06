package node

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (e *Executor) resolveWorkspace(id, path string) (LocalWorkspace, error) {
	w, ok := e.Node.Workspace(id, path)
	if !ok {
		return LocalWorkspace{}, p.ErrForbidden
	}
	// Check the configured root as well as the child on every invocation. A root
	// or intermediate directory replaced by a symlink must not widen authority.
	for _, root := range e.Node.Workspaces {
		if root.ID == id || root.Recursive && p.ChildWorkspace(root.ID, path) == id {
			actual, err := filepath.EvalSymlinks(root.Path)
			if err != nil || actual != root.Path {
				return LocalWorkspace{}, p.ErrForbidden
			}
		}
	}
	actual, err := filepath.EvalSymlinks(w.Path)
	info, statErr := os.Stat(w.Path)
	if err != nil || actual != w.Path || statErr != nil || !info.IsDir() {
		return LocalWorkspace{}, p.ErrForbidden
	}
	return LocalWorkspace{ID: w.ID, Path: w.Path, Resource: w.Resource, Recursive: w.Recursive}, nil
}

func (e *Executor) resolveWorkspaceArgument(ctx context.Context, root LocalWorkspace, arg string) (LocalWorkspace, error) {
	if !root.Recursive {
		return LocalWorkspace{}, p.ErrNotFound
	}
	if filepath.IsAbs(arg) {
		if !p.WithinWorkspace(root.Path, arg) {
			return LocalWorkspace{}, p.ErrNotFound
		}
		return e.resolveWorkspace(p.ChildWorkspace(root.ID, arg), arg)
	}
	// Names are matched uniquely against real directories under this root. Never
	// follow symlinks or choose an arbitrary first match. Stop on read failures.
	var found string
	err := filepath.WalkDir(root.Path, func(path string, entry fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		if !entry.IsDir() || path == root.Path {
			return nil
		}
		rel, err := filepath.Rel(root.Path, path)
		if err != nil {
			return err
		}
		if strings.EqualFold(entry.Name(), arg) || rel == arg {
			if found != "" {
				return p.ErrConflict
			}
			found = path
		}
		return nil
	})
	if err != nil {
		return LocalWorkspace{}, err
	}
	if found == "" {
		return LocalWorkspace{}, p.ErrNotFound
	}
	return e.resolveWorkspace(p.ChildWorkspace(root.ID, found), found)
}
