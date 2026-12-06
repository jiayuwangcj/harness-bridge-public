// hb-lark is a private, single-invocation distribution of the official Feishu
// CLI. It deliberately exposes no shell, interactive login or account switching.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/tool/larkcli"
	"github.com/larksuite/cli/cmd"
	"github.com/larksuite/cli/extension/credential"
	"github.com/larksuite/cli/extension/platform"
)

type credentials struct{ request larkcli.Request }

func (c credentials) Name() string  { return "harness-bridge" }
func (c credentials) Priority() int { return -1000 }
func (c credentials) ResolveAccount(context.Context) (*credential.Account, error) {
	r := c.request
	support := credential.SupportsBot
	if r.Identity == "user" {
		support = credential.SupportsUser
	}
	return &credential.Account{AppID: r.AppID, AppSecret: r.Secret, Brand: credential.BrandFeishu, DefaultAs: credential.Identity(r.Identity), OpenID: r.OpenID, SupportedIdentities: support}, nil
}
func (c credentials) ResolveToken(_ context.Context, s credential.TokenSpec) (*credential.Token, error) {
	r := c.request
	if s.AppID != r.AppID {
		return nil, &credential.BlockError{Provider: c.Name(), Reason: "account mismatch"}
	}
	if s.Type == credential.TokenTypeUAT {
		if r.Identity != "user" || r.UserToken == "" {
			return nil, &credential.BlockError{Provider: c.Name(), Reason: "user authorization unavailable"}
		}
		return &credential.Token{Value: r.UserToken, Scopes: r.Scopes, Source: "harness-bridge"}, nil
	}
	if r.Identity != "bot" {
		return nil, &credential.BlockError{Provider: c.Name(), Reason: "bot identity unavailable"}
	}
	// The official CLI obtains TAT from this account's app credentials.
	return nil, nil
}
func run() int {
	os.Chmod(os.Getenv("HOME"), 0700)
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 256*1024+1))
	if err != nil || len(raw) > 256*1024 {
		return 64
	}
	var r larkcli.Request
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&r) != nil || r.Version != larkcli.Version || r.AppID == "" || len(r.Allow) == 0 || !filepath.IsAbs(r.ContentDir) || larkcli.ValidateArguments(r.Arguments) != nil {
		return 64
	}
	if (r.Identity != "bot" && r.Identity != "user") || (r.Identity == "bot" && r.Secret == "") || (r.Identity == "user" && (r.UserToken == "" || r.OpenID == "")) {
		return 64
	}
	credential.Register(credentials{r})
	platform.Register(platform.NewPlugin("harness-bridge", "0.1.0").Restrict(&platform.Rule{
		Name: "bound-agent-reads", Allow: append(append([]string{}, r.Allow...), "skills/list", "skills/read"),
		MaxRisk: platform.RiskRead,
	}).Observer(platform.After, "audit", platform.All(), func(_ context.Context, inv platform.Invocation) {
		// Metadata only: never argv, API responses, IDs, URLs or error strings.
		f, e := os.OpenFile(filepath.Join(os.Getenv("HOME"), "audit.jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if e != nil {
			return
		}
		defer f.Close()
		risk, _ := inv.Cmd().Risk()
		_ = json.NewEncoder(f).Encode(map[string]any{"command": inv.Cmd().Path(), "risk": risk, "denied": inv.DeniedByPolicy(), "ok": inv.Err() == nil, "time": time.Now().UTC().Format(time.RFC3339Nano)})
	}).MustBuild())
	// Assets are copied verbatim from the pinned official Go module at build
	// time, including LICENSE. They are not host-wide agent skills.
	cmd.SetEmbeddedSkillContent(os.DirFS(filepath.Join(r.ContentDir, "skills")))
	cmd.SetEmbeddedAffordanceContent(os.DirFS(filepath.Join(r.ContentDir, "affordance")))
	os.Args = append([]string{"lark-cli"}, r.Argv...)
	// SupportedIdentities and DefaultAs pin the caller. Not every official
	// command accepts --as/--format (notably skills); JSON is the CLI default.
	return cmd.ExecuteWithOptions(cmd.WithIO(bytes.NewBufferString(r.Stdin), os.Stdout, os.Stderr), cmd.ConcealRestrictedCommands(cmd.HidePolicyDiagnostics()))
}
func main() {
	code := run()
	if code == 64 {
		fmt.Fprintln(os.Stderr, `{"ok":false,"error":{"type":"validation","subtype":"invalid_bridge_request"}}`)
		code = 2
	}
	os.Exit(code)
}
