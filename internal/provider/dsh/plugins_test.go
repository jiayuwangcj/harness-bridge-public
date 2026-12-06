package dsh

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestDSHPluginManagementIsExplicitScopedKeylessAndIndependentOfInference(t *testing.T) {
	d := provider(t, "worker-plugins")
	in := invocation()
	in.Task.Request.Target = p.Target{Node: "node-test", Provider: d.config.ID, Capability: Capability}
	in.Task.Request.Workspace = "work-test"
	op := p.AgentOperation{Version: p.AgentVersion, ID: "install-or-query", Origin: in.Task.Request.Origin, Target: in.Task.Request.Target, Workspace: in.Task.Request.Workspace, Session: in.Task.Request.Session, Action: "plugins", Arguments: json.RawMessage(`{"action":"list"}`)}
	if _, e := d.Manage(t.Context(), op, in.Workspace); e != p.ErrForbidden {
		t.Fatal("plugins enabled without grant", e)
	}
	d.config.Plugins = &PluginConfig{AllowedOrigins: []p.Origin{op.Origin}}
	// No live native agent is needed; an unresolved original invocation must not
	// put plugin status behind the old inference lock or require old model keys.
	d.journal.Receipts["old-unknown"] = &nativeReceipt{Scope: d.scope(op.Origin, op.Session, in.Workspace, "")}
	result, e := d.Manage(t.Context(), op, in.Workspace)
	if e != nil {
		t.Fatal(e)
	}
	var data map[string]string
	if json.Unmarshal(result.Data, &data) != nil {
		t.Fatal("invalid probe")
	}
	if data["root"] != d.pluginRoot(in.Task.Request, in.Workspace) || !filepath.IsAbs(data["root"]) {
		t.Fatal("profile scope missing")
	}
	originalRoot := data["root"]
	tool := &pluginTool{provider: d, invocation: in}
	raw, e := tool.Call(t.Context(), port.ToolCall{ID: "new-agent-read", Arguments: op.Arguments})
	if e != nil {
		t.Fatal(e)
	}
	if !strings.Contains(string(raw), originalRoot) {
		t.Fatal("new parent did not reuse scoped plugin profile")
	}
	for _, change := range []func(*p.AgentOperation){func(o *p.AgentOperation) { o.Origin.Actor = "other" }, func(o *p.AgentOperation) { o.Origin.App = "other" }, func(o *p.AgentOperation) { o.Target.Provider = "other" }} {
		foreign := op
		change(&foreign)
		if _, e = d.Manage(t.Context(), foreign, in.Workspace); e != p.ErrForbidden {
			t.Fatal("foreign plugin access", e)
		}
	}
	for _, change := range []func(*p.Request){func(r *p.Request) { r.Session = "other-session" }, func(r *p.Request) { r.Workspace = "other-workspace" }, func(r *p.Request) { r.Target.Node = "other-node" }, func(r *p.Request) { r.Origin.Thread = "other-thread" }} {
		foreign := in.Task.Request
		change(&foreign)
		if d.pluginRoot(foreign, in.Workspace) == originalRoot {
			t.Fatal("plugin profiles merged")
		}
	}
	if _, e = d.pluginOperation(t.Context(), in.Task.Request, in.Workspace, "bad", json.RawMessage(`{"action":"list","root":"/foreign"}`)); e != p.ErrInvalid {
		t.Fatal("chat-selected profile accepted", e)
	}
}
func TestDSHPluginLostResponseRetainsStableRecoveryID(t *testing.T) {
	d := provider(t, "worker-plugin-crash")
	in := invocation()
	in.Task.Request.Target = p.Target{Node: "node-test", Provider: d.config.ID, Capability: Capability}
	d.config.Plugins = &PluginConfig{AllowedOrigins: []p.Origin{in.Task.Request.Origin}}
	var first string
	for range 2 {
		raw, e := d.pluginOperation(t.Context(), in.Task.Request, in.Workspace, "same-operation", json.RawMessage(`{"action":"install","name":"fake-package","version":"1.0.0"}`))
		if e != nil {
			t.Fatal(e)
		}
		var v map[string]string
		if json.Unmarshal(raw, &v) != nil || v["state"] != "dispatched" || v["id"] == "" {
			t.Fatal("lost response lost recovery", string(raw))
		}
		if first != "" && first != v["id"] {
			t.Fatal("new operation generated during recovery")
		}
		first = v["id"]
	}
	for deadline := time.Now().Add(3 * time.Second); ; {
		d.mu.Lock()
		active := d.pluginActive
		d.mu.Unlock()
		if active == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("installer did not settle")
		}
		time.Sleep(time.Millisecond)
	}
	root := d.pluginRoot(in.Task.Request, in.Workspace)
	count, e := os.ReadFile(filepath.Join(root, "probe-count"))
	if e != nil || string(count) != "x" {
		t.Fatal("installer replayed", e, string(count))
	}
	d = reopen(t, d)
	if _, e = d.pluginOperation(t.Context(), in.Task.Request, in.Workspace, "same-operation", json.RawMessage(`{"action":"install","name":"fake-package","version":"1.0.0"}`)); e != nil {
		t.Fatal(e)
	}
	after, _ := os.ReadFile(filepath.Join(root, "probe-count"))
	if string(after) != "x" {
		t.Fatal("restart replayed package installation")
	}
}
