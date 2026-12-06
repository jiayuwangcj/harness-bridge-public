package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestAgentAliasesMapHarnessCapabilities(t *testing.T) {
	cases := []struct {
		capability string
		provider   string
		want       string
	}{
		{"agent.claude-code.turn.v1", "claude-code-worker-example", "cc"},
		{"agent.codex.turn.v1", "codex-worker-example", "cx"},
		{"agent.cursor.turn.v1", "cursor-agent", "cu"},
		{"agent.antigravity.turn.v1", "antigravity", "agy"},
		{"agent.dsh.turn.v1", "dsh-main", ""},
	}
	for _, tc := range cases {
		choice := p.ExecutionChoice{ID: "target", Target: p.Target{Node: "node", Provider: tc.provider, Capability: tc.capability}}
		if got := agentAlias(choice); got != tc.want {
			t.Fatalf("%s/%s alias = %q, want %q", tc.capability, tc.provider, got, tc.want)
		}
	}
}

func TestResolveAgentAliasPrefersCurrentTargetAndRequiresUnambiguousChoice(t *testing.T) {
	ccA := p.ExecutionChoice{ID: "claude-worker-example", Target: p.Target{Node: "worker-example-claude", Provider: "claude-code-worker-example", Capability: "agent.claude-code.turn.v1"}}
	ccB := p.ExecutionChoice{ID: "claude-linux-node", Target: p.Target{Node: "linux-node-claude", Provider: "claude-code-linux-node", Capability: "agent.claude-code.turn.v1"}}
	cx := p.ExecutionChoice{ID: "codex-worker-example", Target: p.Target{Node: "worker-example", Provider: "codex-worker-example", Capability: "agent.codex.turn.v1"}}
	cu := p.ExecutionChoice{ID: "cursor-worker-example", Target: p.Target{Node: "cursor", Provider: "cursor-agent", Capability: "agent.cursor.turn.v1"}}
	agy := p.ExecutionChoice{ID: "antigravity-worker-example", Target: p.Target{Node: "antigravity", Provider: "antigravity", Capability: "agent.antigravity.turn.v1"}}
	choices := []p.ExecutionChoice{ccA, ccB, cx, cu, agy}
	for _, tc := range []struct{ arg, want string }{
		{"cc", "claude-worker-example"},
		{"CC", "claude-worker-example"},
		{"cx", "codex-worker-example"},
		{"cu", "cursor-worker-example"},
		{"agy", "antigravity-worker-example"},
		{"codex-worker-example", "codex-worker-example"},
	} {
		selected, err := resolveAgentChoice(tc.arg, choices, ccA.Target)
		if err != nil || selected.ID != tc.want {
			t.Fatalf("%q resolved to %v/%v, want %s", tc.arg, selected, err, tc.want)
		}
	}
	if _, err := resolveAgentChoice("nope", choices, ccA.Target); !errors.Is(err, p.ErrNotFound) {
		t.Fatalf("unknown alias error = %v", err)
	}
	if selected, err := resolveAgentChoice("cc", choices, ccB.Target); err != nil || selected.ID != ccB.ID {
		t.Fatalf("current cc target not preferred: %v/%v", selected, err)
	}
	if _, err := resolveAgentChoice("cc", choices, cx.Target); !errors.Is(err, p.ErrConflict) {
		t.Fatalf("ambiguous cc alias error = %v", err)
	}
}

func TestAgentAliasSwitchStoresTargetIDAndShowsAliases(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	binding := *c.Routes[0].Binding
	cc := p.ExecutionChoice{ID: "claude-worker-example", Target: p.Target{Node: c.Routes[0].Target.Node, Provider: "claude-code-worker-example", Capability: "agent.claude-code.turn.v1"}, Binding: &binding}
	cx := p.ExecutionChoice{ID: "codex-worker-example", Target: p.Target{Node: c.Routes[0].Target.Node, Provider: "codex-worker-example", Capability: "agent.codex.turn.v1"}, Binding: &binding}
	c.Routes[0].Targets = []p.ExecutionChoice{cc, cx}
	client := &managedClient{}
	client.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		switch op.Action {
		case "workspaces":
			raw, _ := json.Marshal(workspaceInfo{Workspace: op.Workspace, Path: binding.Path})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		case "session_busy":
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":false}`)}, nil
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`[]`)}, nil
	}
	f, e := Open(t.Context(), c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = f.Accept(t.Context(), event(t, "alias-list", "/agent")); e != nil {
		t.Fatal(e)
	}
	if e = f.DialogueOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	var text string
	if e = f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE message=?", "alias-list").Scan(&text); e != nil || !strings.Contains(text, "cc") || !strings.Contains(text, "cx") {
		t.Fatalf("alias list = %q, %v", text, e)
	}
	switchTo := func(id, alias, wantID string) {
		if e := f.Accept(t.Context(), event(t, id, "/agent "+alias)); e != nil {
			t.Fatal(e)
		}
		if e := f.DialogueOnce(t.Context()); e != nil {
			t.Fatal(e)
		}
		if e := f.ControlOnce(t.Context()); e != nil {
			t.Fatal(e)
		}
		var stored string
		if e := f.db.QueryRow("SELECT choice FROM hb_feishu_targets WHERE origin=?", p.Fingerprint(c.Routes[0].Origin)).Scan(&stored); e != nil || stored != wantID {
			t.Fatalf("%s stored %q, want %q: %v", alias, stored, wantID, e)
		}
	}
	switchTo("alias-cc", "cc", cc.ID)
	if f.route(c.Routes[0].Origin).Target != cc.Target {
		t.Fatal("cc target mismatch")
	}
	switchTo("alias-cx", "cx", cx.ID)
	if f.route(c.Routes[0].Origin).Target != cx.Target {
		t.Fatal("cx target mismatch")
	}
}
