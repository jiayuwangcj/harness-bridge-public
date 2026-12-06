package feishu

import (
	"encoding/json"
	"path/filepath"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestRecursiveGroupAutoBindingPersistsChildAndPassesPathToManagement(t *testing.T) {
	c := projectConfig(t)
	c.Routes[0].Workspaces = []string{"root"}
	root := filepath.Join(c.StateDir, "workspace")
	project := filepath.Join(root, "github", "project")
	cl := projectClient(c)
	previous := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action != "workspaces" {
			return previous(op)
		}
		var args struct {
			Resolve string `json:"resolve"`
		}
		_ = json.Unmarshal(op.Arguments, &args)
		v := workspaceInfo{Workspace: op.Workspace, Path: filepath.Join(c.StateDir, "primary"), Resource: "primary"}
		if op.Workspace == "root" {
			v = workspaceInfo{Workspace: "root", Path: root, Resource: "tree", Recursive: true}
			if args.Resolve != "" {
				v.Workspace = p.ChildWorkspace("root", project)
				v.Path = project
			}
		} else if op.Workspace == p.ChildWorkspace("root", project) {
			if op.WorkspacePath != project {
				t.Fatal("child management omitted its selected path")
			}
			v = workspaceInfo{Workspace: op.Workspace, Path: project, Resource: "tree"}
		}
		raw, _ := json.Marshal(v)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	f := openProject(t, c, cl)
	e := projectEvent(t, "join", "new-group", "", "/help")
	if err := f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	if bound, err := f.bindGroupFromName(t.Context(), in.Request.Origin, "project"); err != nil || !bound {
		t.Fatal("recursive group did not bind", bound, err)
	}
	route := f.route(in.Request.Origin)
	if route.Binding == nil || route.Binding.Path != project || route.Workspace != p.ChildWorkspace("root", project) {
		t.Fatal("wrong child binding", route)
	}
	applyWorkspaceRoute(&in, *route)
	if _, err := f.agentWorkspaceInfo(t.Context(), "read-child", in); err != nil {
		t.Fatal(err)
	}
	if !f.authorizedWorkspace(*f.baseRoute(in.Request.Origin), in.Request) {
		t.Fatal("derived workspace rejected by frontend authorization")
	}
	// Reload only persisted bindings, as a new frontend does on restart.
	f.workspaceBindings.Delete(f.bindingKey(in.Request.Origin, in.Request.Target))
	if err := f.openWorkspaceBindings(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := f.route(in.Request.Origin); got.Binding == nil || got.Binding.Path != project || got.Session != route.Session {
		t.Fatal("restart lost directory/session")
	}
	if cl.submissions != 0 {
		t.Fatal("initialization submitted engineering work")
	}
}
