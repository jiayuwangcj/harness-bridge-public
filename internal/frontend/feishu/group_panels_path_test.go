package feishu

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestProjectPanelStatusCarriesBoundChildWorkspacePath(t *testing.T) {
	c := projectConfig(t)
	c.Routes[0].Workspaces = []string{"workspace"}
	cl := projectClient(c)
	root := filepath.Join(t.TempDir(), "workspace-root")
	child := filepath.Join(root, "child-project")
	if err := os.MkdirAll(child, 0o700); err != nil {
		t.Fatal(err)
	}
	childID := p.ChildWorkspace("workspace", child)
	var status p.AgentOperation
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "workspaces" {
			var args struct {
				Resolve string `json:"resolve"`
			}
			_ = json.Unmarshal(op.Arguments, &args)
			var v workspaceInfo
			switch {
			case args.Resolve != "":
				v = workspaceInfo{Workspace: childID, Path: child, Resource: "host-workspace"}
			case op.Workspace == "workspace":
				v = workspaceInfo{Workspace: "workspace", Path: root, Resource: "host-workspace", Recursive: true}
			default:
				v = workspaceInfo{Workspace: op.Workspace, Path: filepath.Join(c.StateDir, op.Workspace), Resource: "host-" + op.Workspace}
			}
			raw, _ := json.Marshal(v)
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		}
		if op.Action == "status" {
			status = op
		}
		return base(op)
	}
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "child-panel", "child-group", "/workspace child-project")
	if err := f.selectWorkspace(t.Context(), "child-panel", in, "child-project"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.projectPanelBody(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	if status.Workspace != childID || status.WorkspacePath != child {
		t.Fatalf("status scope = %q/%q, want %q/%q", status.Workspace, status.WorkspacePath, childID, child)
	}
}
