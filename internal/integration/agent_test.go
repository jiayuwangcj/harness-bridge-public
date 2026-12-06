package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"testing"
	"time"
)

func TestRemoteAgentManagementUsesAuthenticatedNodeLinkWithoutInference(t *testing.T) {
	seen := make(chan string, 4)
	implementation := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", manage: func(ctx context.Context, op p.AgentOperation, path string) (p.AgentResponse, error) {
		seen <- path
		if op.Action == "block" {
			<-ctx.Done()
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"models":[]}`)}, nil
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": implementation})
	r := request("frontend-a", "alpha", "agent", "test.agent.v1")
	r.Session = "logical"
	acl := e.service.Policy.(coordinator.ACL)
	e.service.Policy = append(acl, coordinator.Grant{Subject: "frontend-a", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session})
	op := p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "models", Arguments: json.RawMessage(`{}`)}
	out, err := e.clients["frontend-a"].Manage(t.Context(), op, "")
	check(t, err)
	if out.Version != p.AgentVersion || implementation.calls.Load() != 0 {
		t.Fatal("management invoked inference")
	}
	select {
	case path := <-seen:
		if path == "" || path == r.Workspace {
			t.Fatal("workspace not host resolved")
		}
	case <-time.After(time.Second):
		t.Fatal("not routed")
	}
	other := op
	other.Origin.Actor = "other"
	if _, err = e.clients["frontend-a"].Manage(t.Context(), other, ""); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("cross-actor management")
	}
	if _, err = e.clients["frontend-b"].Manage(t.Context(), op, ""); err == nil {
		t.Fatal("wrong frontend allowed")
	}
	op.Action = "block"
	done := make(chan error, 1)
	go func() { _, err := e.clients["frontend-a"].Manage(t.Context(), op, ""); done <- err }()
	select {
	case <-seen:
	case <-time.After(time.Second):
		t.Fatal("management not active")
	}
	e.hub.Disconnect("alpha")
	select {
	case err := <-done:
		if !errors.Is(err, p.ErrUnavailable) {
			t.Fatal("disconnect not surfaced", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("query stuck after disconnect")
	}
}

func TestNodeWorkspaceManagementDoesNotRequireProviderManagementAndRejectsOtherPaths(t *testing.T) {
	implementation := &provider{id: "compute", capability: "test.compute.v1", kind: "compute"}
	e := cluster(t, map[string]*provider{"alpha/compute": implementation})
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	r.Session = "explicit-path"
	acl := e.service.Policy.(coordinator.ACL)
	e.service.Policy = append(acl, coordinator.Grant{Subject: "frontend-a", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session})
	op := p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "workspaces", Arguments: json.RawMessage(`{}`)}
	out, err := e.clients["frontend-a"].Manage(t.Context(), op, "")
	check(t, err)
	var info struct {
		Workspace string `json:"workspace"`
		Path      string `json:"path"`
	}
	if json.Unmarshal(out.Data, &info) != nil || info.Path == "" || info.Workspace != r.Workspace || implementation.calls.Load() != 0 {
		t.Fatal("node path metadata unavailable")
	}
	r.WorkspacePath = "/unconfigured/path"
	if _, err = e.clients["frontend-a"].Submit(t.Context(), r); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("mismatched explicit path admitted", err)
	}
	r.WorkspacePath = info.Path
	task, err := e.clients["frontend-a"].Submit(t.Context(), r)
	check(t, err)
	eventually(t, func() bool {
		current, e := e.clients["frontend-a"].Get(t.Context(), task.ID)
		return e == nil && current.State == p.Succeeded
	})
}

func TestCapabilitiesCanRequireExactWorkspacePathBeforeAdmission(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			store := localStore(t)
			if backend == "postgres" {
				store = postgresStore(t)
			}
			d := descriptor("explicit-path-node")
			d.Providers[0].Capabilities[0].RequiresWorkspacePath = true
			d.Workspaces[0].Path = "/authorized/primary"
			_, e := store.Register(t.Context(), d)
			check(t, e)
			r := request("frontend-a", d.ID, "compute", "test.compute.v1")
			who := p.Principal{ID: "frontend-a", Role: "frontend"}
			if _, e = store.Submit(t.Context(), who, r); !errors.Is(e, p.ErrInvalid) {
				t.Fatal("missing path admitted", e)
			}
			r.WorkspacePath = "/unconfigured/path"
			if _, e = store.Submit(t.Context(), who, r); !errors.Is(e, p.ErrForbidden) {
				t.Fatal("wrong path admitted", e)
			}
			r.WorkspacePath = "/authorized/primary"
			task, e := store.Submit(t.Context(), who, r)
			check(t, e)
			if task.Request.WorkspacePath != r.WorkspacePath {
				t.Fatal("path not persisted")
			}
		})
	}
}
