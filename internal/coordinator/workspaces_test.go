package coordinator

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"testing"
)

func TestWorkspaceChoicesDoNotExpandOriginTargetOrSessionAuthorization(t *testing.T) {
	o := p.Origin{Frontend: "front", Platform: "synthetic", App: "app", Tenant: "tenant", Kind: "group", Chat: "chat", Actor: "actor"}
	target := p.Target{Node: "node", Provider: "provider", Capability: "turn"}
	a := ACL{{Subject: "front", Origin: o, Target: target, Workspace: "primary", Workspaces: []string{"other"}, Session: "base", AllowTopics: true}}
	who := p.Principal{ID: "front", Role: "frontend"}
	r := p.Request{Origin: o, Target: target, Workspace: "other", Session: p.WorkspaceSession("base", "other")}
	if a.Authorize(context.Background(), who, r) != nil {
		t.Fatal("configured choice rejected")
	}
	bad := r
	bad.Session = "base"
	if a.Authorize(context.Background(), who, bad) == nil {
		t.Fatal("cross-directory context accepted")
	}
	bad = r
	bad.Workspace = "unconfigured"
	if a.Authorize(context.Background(), who, bad) == nil {
		t.Fatal("unconfigured path accepted")
	}
	bad = r
	bad.Origin.Actor = "other"
	if a.Authorize(context.Background(), who, bad) == nil {
		t.Fatal("cross actor accepted")
	}
	r.Origin.Thread = "topic"
	r.Session = p.WorkspaceSession(p.Key("base", "topic"), "other")
	if a.Authorize(context.Background(), who, r) != nil {
		t.Fatal("topic choice rejected")
	}
}

func TestRecursiveWorkspaceGrantKeepsEachDirectorySessionAndOrigin(t *testing.T) {
	o := p.Origin{Frontend: "front", Platform: "synthetic", App: "app", Tenant: "tenant", Kind: "group", Chat: "chat", Actor: "actor"}
	target := p.Target{Node: "node", Provider: "provider", Capability: "turn"}
	a := ACL{{Subject: "front", Origin: o, Target: target, Workspace: "primary", Workspaces: []string{"root"}, Session: "base", AllowTopics: true}}
	path := "/srv/workspace/project"
	id := p.ChildWorkspace("root", path)
	r := p.Request{Origin: o, Target: target, Workspace: id, WorkspacePath: path, Session: p.WorkspaceSession("base", id)}
	who := p.Principal{ID: "front", Role: "frontend"}
	if err := a.Authorize(t.Context(), who, r); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*p.Request){
		func(v *p.Request) { v.WorkspacePath += "/other" },
		func(v *p.Request) { v.Session = p.WorkspaceSession("base", "root") },
		func(v *p.Request) { v.Origin.Actor = "other" },
		func(v *p.Request) { v.Target.Node = "other" },
		func(v *p.Request) { v.Workspace = p.ChildWorkspace("ungranted", path) },
	} {
		bad := r
		mutate(&bad)
		if a.Authorize(t.Context(), who, bad) == nil {
			t.Fatal("cross-directory or cross-origin access accepted", bad)
		}
	}
	r.Origin.Thread = "topic"
	r.Session = p.WorkspaceSession(p.Key("base", "topic"), id)
	if err := a.Authorize(t.Context(), who, r); err != nil {
		t.Fatal(err)
	}
}
