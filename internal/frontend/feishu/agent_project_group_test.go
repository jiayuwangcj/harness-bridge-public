package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// A project-group binding is target-independent. The owner's base route may
// grant only its own workspace while a target choice grants the bound project
// workspace; the bound group must still advertise same-worktree workers.
func TestProjectGroupBoundWorkspaceAdvertisesTargetChoices(t *testing.T) {
	group := p.Origin{Frontend: "front-synthetic", Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "group", Chat: "group-synthetic", Actor: "user-synthetic"}
	owner := p.Origin{Frontend: group.Frontend, Platform: group.Platform, App: group.App, Tenant: group.Tenant, Kind: "p2p", Chat: "owner-synthetic", Actor: group.Actor}
	base := p.Target{Node: "linux-node", Provider: "dsh-main", Capability: "agent.dsh.turn.v1"}
	cc := p.ExecutionChoice{ID: "claude-worker-example", Target: p.Target{Node: "worker-example-claude", Provider: "claude-code-worker-example", Capability: "agent.claude-code.turn.v1"}, Workspaces: []string{"harness-bridge"}}
	cx := p.ExecutionChoice{ID: "worker-example", Target: p.Target{Node: "worker-example", Provider: "codex-worker-example", Capability: "agent.codex.turn.v1"}, Workspaces: []string{"harness-bridge"}}
	agy := p.ExecutionChoice{ID: "agy", Target: p.Target{Node: "worker-example", Provider: "antigravity-worker-example", Capability: "agent.antigravity.turn.v1"}, Workspaces: []string{"harness-bridge"}}
	c := Config{
		ID: group.Frontend, AppID: group.App, BotOpenID: "bot", StateDir: filepath.Join(t.TempDir(), "front"), ProjectGroups: true,
		Routes: []Route{{
			Origin: owner, Target: base, Workspace: "assistant", Session: "bot-session",
			Targets: []p.ExecutionChoice{cc, cx, agy},
		}},
	}
	client := &managedClient{}
	client.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		switch op.Action {
		case "workspaces":
			raw, _ := json.Marshal(workspaceInfo{Workspace: op.Workspace, Path: "/workspace/" + op.Workspace, Resource: "same-worktree"})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		case "session_busy":
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":false}`)}, nil
		default:
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{}`)}, nil
		}
	}
	f, err := Open(context.Background(), c, client, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	f.projectGroups.Store(groupRoot(group), projectGroup{Origin: group, Choice: "claude-worker-example", Name: "harness-bridge"})
	binding := p.WorkspaceBinding{Workspace: "harness-bridge", Path: "/workspace/harness-bridge"}
	f.workspaceBindings.Store(f.bindingKey(group, base), binding)
	f.selections.Store(p.Fingerprint(group), "claude-worker-example")
	in := Inbound{Request: p.Request{Version: p.Version, RequestID: "task-synthetic", Origin: group, Target: cc.Target, Workspace: binding.Workspace, WorkspacePath: binding.Path, Session: "session-synthetic"}}

	found := map[string]bool{}
	for _, choice := range f.availableAgentChoices(context.Background(), "project-group-bound", in) {
		found[choice.ID] = true
	}
	for _, want := range []string{cc.ID, cx.ID, agy.ID} {
		if !found[want] {
			t.Fatalf("bound project group omitted target %q; choices=%v", want, found)
		}
	}
}
