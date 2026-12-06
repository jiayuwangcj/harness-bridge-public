// Package larkcli binds the official CLI to an explicit source identity. The
// model supplies structured argv, never a shell command or credential selector.
package larkcli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const Version = "hb.lark.cli.v1"

type Account struct {
	AppID         string `json:"app_id"`
	SecretFile    string `json:"secret_file,omitempty"`
	Identity      string `json:"identity"`
	OpenID        string `json:"open_id,omitempty"`
	UserTokenFile string `json:"user_token_file,omitempty"`
	Scopes        string `json:"scopes,omitempty"`
}
type Grant struct {
	Origin      p.Origin `json:"origin"`
	AccountFile string   `json:"account_file"`
}
type Config struct {
	Binary     string   `json:"binary"`
	ContentDir string   `json:"content_dir"`
	StateDir   string   `json:"state_dir"`
	Allow      []string `json:"allow"`
	Grants     []Grant  `json:"grants"`
}
type Arguments struct {
	Argv  []string `json:"argv"`
	Stdin string   `json:"stdin,omitempty"`
}

// Request travels on a private anonymous pipe, not argv or environment. The
// child executes exactly once; transport failure never retries the command.
type Request struct {
	Version string `json:"version"`
	Arguments
	AppID      string   `json:"app_id"`
	Secret     string   `json:"secret,omitempty"`
	Identity   string   `json:"identity"`
	OpenID     string   `json:"open_id,omitempty"`
	UserToken  string   `json:"user_token,omitempty"`
	Scopes     string   `json:"scopes,omitempty"`
	Allow      []string `json:"allow"`
	ContentDir string   `json:"content_dir"`
}
type source struct{ config Config }
type bound struct {
	source     *source
	invocation port.Invocation
	grant      Grant
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || !filepath.IsAbs(c.Binary) || !filepath.IsAbs(c.ContentDir) || !filepath.IsAbs(c.StateDir) || len(c.Grants) == 0 || len(c.Allow) == 0 {
		return nil, p.ErrInvalid
	}
	if f, e := os.Stat(c.Binary); e != nil || !f.Mode().IsRegular() || f.Mode().Perm()&0111 == 0 {
		return nil, p.ErrInvalid
	}
	if _, e := os.Stat(filepath.Join(c.ContentDir, "skills", "lark-shared", "SKILL.md")); e != nil {
		return nil, p.ErrInvalid
	}
	if e := os.MkdirAll(c.StateDir, 0700); e != nil {
		return nil, p.ErrInvalid
	}
	if f, e := os.Lstat(c.StateDir); e != nil || !f.IsDir() || f.Mode().Perm()&0077 != 0 {
		return nil, p.ErrInvalid
	}
	seen := map[p.Origin]bool{}
	for _, g := range c.Grants {
		if g.Origin.Validate() != nil || g.Origin.Platform != "feishu" || seen[g.Origin] {
			return nil, p.ErrInvalid
		}
		seen[g.Origin] = true
		if _, e := readAccount(g); e != nil {
			return nil, e
		}
	}
	return &source{c}, nil
}
func readAccount(g Grant) (Account, error) {
	var a Account
	r, e := privatefile.Read(g.AccountFile)
	if e != nil {
		return a, e
	}
	d := json.NewDecoder(bytes.NewReader(r))
	d.DisallowUnknownFields()
	if d.Decode(&a) != nil || a.AppID != g.Origin.App || (a.Identity != "bot" && a.Identity != "user") {
		return a, p.ErrInvalid
	}
	if a.Identity == "user" && (a.OpenID != g.Origin.Actor || a.UserTokenFile == "") {
		return a, p.ErrForbidden
	}
	if a.Identity == "bot" && a.SecretFile == "" {
		return a, p.ErrInvalid
	}
	return a, nil
}
func (s *source) Bind(in port.Invocation) []port.Tool {
	for _, g := range s.config.Grants {
		if g.Origin == in.Task.Request.Origin {
			return []port.Tool{&bound{s, in, g}}
		}
	}
	return nil
}
func (b *bound) Definition() port.ToolDefinition {
	return port.ToolDefinition{
		Name: "feishu_cli", Description: "Run official Feishu CLI READ operations for the current chat's bound identity. Only THIS CLI tool is read-only; this does not restrict other provided tools. Use conversation_card for sending/updating cards and botfather for bot creation when those tools are provided. Do not attempt im write commands through this CLI. First read: skills read lark-shared; then the relevant skill/help. argv is an array without lark-cli. User and bot permissions differ; never claim actions without successful results. Credentials, identity and workspace are selected by the host.",
		Parameters: json.RawMessage(`{"type":"object","properties":{"argv":{"type":"array","items":{"type":"string"}},"stdin":{"type":"string"}},"required":["argv"],"additionalProperties":false}`),
	}
}
func ValidateArguments(a Arguments) error {
	if len(a.Argv) == 0 || len(a.Argv) > 80 || len(a.Stdin) > 128*1024 {
		return p.ErrInvalid
	}
	for _, s := range a.Argv {
		if len(s) > 16384 || strings.ContainsAny(s, "\x00\r\n") || strings.HasPrefix(s, "@") {
			return p.ErrInvalid
		}
		flag, _, _ := strings.Cut(s, "=")
		switch flag {
		case "--", "--as", "--profile", "--app", "--user", "--account", "--format", "--debug", "--verbose", "--help-all", "--yes", "--confirm", "-y":
			return p.ErrForbidden
		}
	}
	return nil
}

type capped struct {
	bytes.Buffer
	over bool
}

func (b *capped) Write(v []byte) (int, error) {
	n := len(v)
	room := 128*1024 - b.Len()
	if room < len(v) {
		b.over = true
		v = v[:max(0, room)]
	}
	_, _ = b.Buffer.Write(v)
	return n, nil
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var args Arguments
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil {
		return nil, p.ErrInvalid
	}
	if e := ValidateArguments(args); e != nil {
		return nil, e
	}
	a, e := readAccount(b.grant)
	if e != nil {
		return nil, e
	}
	r := Request{Version: Version, Arguments: args, AppID: a.AppID, Identity: a.Identity, OpenID: a.OpenID, Scopes: a.Scopes, Allow: b.source.config.Allow, ContentDir: b.source.config.ContentDir}
	if a.SecretFile != "" {
		v, e := privatefile.Read(a.SecretFile)
		if e != nil {
			return nil, e
		}
		r.Secret = strings.TrimSpace(string(v))
	}
	if a.Identity == "user" {
		v, e := privatefile.Read(a.UserTokenFile)
		if e != nil {
			return nil, e
		}
		r.UserToken = strings.TrimSpace(string(v))
		if r.UserToken == "" {
			return nil, p.ErrUnavailable
		}
	}
	data, _ := json.Marshal(r)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.source.config.Binary)
	cmd.Dir = b.invocation.Workspace
	// A different CLI home per full origin. No inherited env tokens, proxy
	// credentials, selected profiles or the model provider's API key.
	home := filepath.Join(b.source.config.StateDir, p.Key(a.AppID, b.grant.Origin.Tenant, b.grant.Origin.Kind, b.grant.Origin.Chat, b.grant.Origin.Thread, b.grant.Origin.Actor, b.grant.Origin.Frontend))
	if e := os.MkdirAll(home, 0700); e != nil {
		return nil, p.ErrUnavailable
	}
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "LARKSUITE_CLI_CONFIG_DIR=" + home, "LARKSUITE_CLI_NO_UPDATE_NOTIFIER=1", "LARKSUITE_CLI_NO_SKILLS_NOTIFIER=1", "LANG=C.UTF-8"}
	cmd.Stdin = bytes.NewReader(data)
	var out, errOut capped
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	err := cmd.Run()
	if ctx.Err() != nil {
		return nil, p.ErrUnavailable
	}
	text := out.String()
	if err != nil {
		text = errOut.String()
	}
	// Do not forward arbitrary CLI diagnostics or raw credential material.
	for _, secret := range []string{r.Secret, r.UserToken} {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, "[redacted]")
		}
	}
	if out.over || errOut.over {
		return json.Marshal(map[string]any{"ok": false, "error": "output_limit", "hint": "Narrow the query or use pagination."})
	}
	var value any
	if json.Unmarshal([]byte(text), &value) != nil {
		if err != nil {
			return json.Marshal(map[string]any{"ok": false, "error": "cli_failed", "hint": "Read command --help; check identity and permissions."})
		}
		value = map[string]any{"ok": true, "text": text}
	}
	return json.Marshal(value)
}

var _ io.Writer = (*capped)(nil)
