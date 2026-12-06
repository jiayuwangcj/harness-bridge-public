package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/tool/larkcli"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// The subprocess executes the same wrapper entry point and pinned official CLI,
// without a build per test or any live account/network request.
func TestMain(m *testing.M) {
	if len(os.Args) == 1 {
		os.Exit(run())
	}
	os.Exit(m.Run())
}
func fixture(t *testing.T) (port.ToolSource, port.Invocation, string) {
	t.Helper()
	root := t.TempDir()
	out, e := exec.Command("go", "env", "GOMODCACHE").Output()
	if e != nil {
		t.Fatal(e)
	}
	content := filepath.Join(strings.TrimSpace(string(out)), "github.com/larksuite/cli@v1.0.99")
	origin := p.Origin{Frontend: "front-synthetic", Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "p2p", Chat: "chat-synthetic", Actor: "user-synthetic"}
	secret := filepath.Join(root, "secret")
	if e = os.WriteFile(secret, []byte("private-test-value"), 0600); e != nil {
		t.Fatal(e)
	}
	account := filepath.Join(root, "account.json")
	raw, _ := json.Marshal(larkcli.Account{AppID: origin.App, SecretFile: secret, Identity: "bot"})
	if e = os.WriteFile(account, raw, 0600); e != nil {
		t.Fatal(e)
	}
	state := filepath.Join(root, "state")
	raw, _ = json.Marshal(larkcli.Config{Binary: os.Args[0], StateDir: state, ContentDir: content, Allow: []string{"whoami", "docs/**", "im/**"}, Grants: []larkcli.Grant{{Origin: origin, AccountFile: account}}})
	source, e := larkcli.New(raw)
	if e != nil {
		t.Fatal(e)
	}
	return source, port.Invocation{Workspace: root, Task: p.Task{Request: p.Request{Origin: origin}}}, state
}
func call(t *testing.T, tool port.Tool, argv ...string) map[string]any {
	t.Helper()
	args, _ := json.Marshal(larkcli.Arguments{Argv: argv})
	raw, e := tool.Call(context.Background(), port.ToolCall{ID: "synthetic-call", Arguments: args})
	if e != nil {
		t.Fatal(e)
	}
	if strings.Contains(string(raw), "private-test-value") {
		t.Fatal("credential leaked")
	}
	var value map[string]any
	if json.Unmarshal(raw, &value) != nil {
		t.Fatal("invalid result")
	}
	return value
}
func TestBoundOfficialCLIReadsSkillsAndDeniesWrites(t *testing.T) {
	source, in, state := fixture(t)
	tools := source.Bind(in)
	if len(tools) != 1 {
		t.Fatal("missing tool")
	}
	tool := tools[0]
	identity := call(t, tool, "whoami")
	if identity["identity"] != "bot" {
		t.Fatal("wrong bound identity")
	}
	skill := call(t, tool, "skills", "read", "lark-shared")
	if skill["ok"] != true || !strings.Contains(skill["text"].(string), "lark-shared") {
		t.Fatal("official skill unavailable")
	}
	denied := call(t, tool, "im", "+messages-send", "--chat-id", "synthetic", "--text", "no send")
	if denied["ok"] != false || denied["error"].(map[string]any)["subtype"] != "command_unavailable" {
		t.Fatal("write not denied")
	}
	if call(t, tool, "auth", "login")["ok"] != false {
		t.Fatal("interactive login exposed")
	}
	files, e := filepath.Glob(filepath.Join(state, "*", "audit.jsonl"))
	if e != nil || len(files) != 1 {
		t.Fatal("missing per-origin audit")
	}
	raw, _ := os.ReadFile(files[0])
	if strings.Contains(string(raw), "private-test-value") || strings.Contains(string(raw), "no send") {
		t.Fatal("private audit content")
	}
}
func TestToolBindingRejectsCrossOriginAndSelectors(t *testing.T) {
	source, in, _ := fixture(t)
	for _, change := range []func(*p.Origin){func(o *p.Origin) { o.Tenant = "other" }, func(o *p.Origin) { o.App = "other" }, func(o *p.Origin) { o.Actor = "other" }, func(o *p.Origin) { o.Thread = "other" }, func(o *p.Origin) { o.Frontend = "other" }} {
		other := in
		change(&other.Task.Request.Origin)
		if len(source.Bind(other)) != 0 {
			t.Fatal("cross-origin tool grant")
		}
	}
	tool := source.Bind(in)[0]
	for _, argv := range [][]string{{"whoami", "--as=user"}, {"whoami", "--profile", "other"}, {"skills", "read", "@/secret"}, {"whoami", "--", "--as", "user"}} {
		raw, _ := json.Marshal(larkcli.Arguments{Argv: argv})
		if _, e := tool.Call(context.Background(), port.ToolCall{Arguments: raw}); e == nil {
			t.Fatal("selector admitted")
		}
	}
}
func TestEachInstanceFreshAgentUsesCLIAfterCredentialFileRepair(t *testing.T) {
	for _, instance := range []string{"first", "second"} {
		t.Run(instance, func(t *testing.T) {
			source, in, _ := fixture(t)
			secret := filepath.Join(in.Workspace, "secret")
			if err := os.Chmod(secret, 0644); err != nil {
				t.Fatal(err)
			}
			args := json.RawMessage(`{"argv":["whoami"]}`)
			if _, err := source.Bind(in)[0].Call(t.Context(), port.ToolCall{ID: "old-call", Arguments: args}); err == nil {
				t.Fatal("revoked credential used")
			}
			if err := os.Chmod(secret, 0600); err != nil {
				t.Fatal(err)
			}
			in.Task.ID, in.Task.Attempt = "fresh-agent", "fresh-attempt"
			if call(t, source.Bind(in)[0], "whoami")["identity"] != "bot" {
				t.Fatal("new agent retained old credential failure")
			}
		})
	}
}
