package botmanager

import (
	"bytes"
	"context"
	"encoding/json"
	management "github.com/jiayuwangcj/harness-bridge-public/internal/botmanager"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
	"strings"
)

type Config struct {
	CAFile            string     `json:"ca_file,omitempty"`
	Endpoint          string     `json:"endpoint"`
	TokenFile         string     `json:"token_file"`
	AllowInsecureHTTP bool       `json:"allow_insecure_http,omitempty"`
	Origins           []p.Origin `json:"origins"`
}
type source struct{ config Config }
type bound struct {
	config     Config
	invocation port.Invocation
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || len(c.Origins) == 0 || c.TokenFile == "" {
		return nil, p.ErrInvalid
	}
	if _, err := management.NewClient(c.Endpoint, strings.Repeat("x", 32), c.AllowInsecureHTTP); err != nil {
		return nil, err
	}
	seen := map[p.Origin]bool{}
	for _, o := range c.Origins {
		if o.Validate() != nil || o.Kind != "p2p" || o.Thread != "" || seen[o] {
			return nil, p.ErrInvalid
		}
		seen[o] = true
	}
	return &source{c}, nil
}
func (s *source) Bind(in port.Invocation) []port.Tool {
	if in.Task.Request.Parent != "" {
		return nil
	}
	for _, o := range s.config.Origins {
		if o == in.Task.Request.Origin {
			return []port.Tool{&bound{s.config, in}}
		}
	}
	return nil
}
func (b *bound) Definition() port.ToolDefinition {
	return port.ToolDefinition{
		Name: "botfather", Description: "Create and connect an additional bot when the user explicitly requests it. This tool authorizes bot enrollment independently of the read-only CLI; do not refuse creation because feishu_cli is read-only. begin returns a user authorization link immediately; the human completes creation in Feishu, then status provides a /pair command to send in the NEW bot's private chat. If conversation_card is provided, it can present the returned authorization link as a button. alias is a local unique label; actual app name is set on the authorization page. Use status (omit alias to list) to resume; never create another alias to recover uncertain results. begin on the same alias is idempotent; it can renew expired pairing without creating another app. cancel stops local enrollment only and does not delete a platform app. New apps request all-group-message access on the creation confirmation page. Use authorize with an existing alias to return a mobile confirmation link that adds missing platform permissions to that same app; this does not create another app or reset its sessions. Use status to recover the same authorization operation. Do not claim group access is ready until permissions.state=granted; configured and connected only prove the route and connection. Verification links and pairing commands are private to this authorized conversation. No credentials are returned. New bots have separate sessions and do not inherit this management tool.",
		Parameters: json.RawMessage(`{"type":"object","properties":{"action":{"type":"string","enum":["begin","status","cancel","authorize"]},"alias":{"type":"string","maxLength":64}},"required":["action"],"additionalProperties":false}`),
	}
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var args struct {
		Action string `json:"action"`
		Alias  string `json:"alias"`
	}
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF || args.Action != "begin" && args.Action != "status" && args.Action != "cancel" && args.Action != "authorize" || (args.Alias == "" && args.Action != "status") || (args.Alias != "" && !p.ValidPeerID(args.Alias)) {
		return nil, p.ErrInvalid
	}
	raw, err := privatefile.Read(b.config.TokenFile)
	if err != nil {
		return nil, p.ErrForbidden
	}
	c, err := management.NewClient(b.config.Endpoint, strings.TrimSpace(string(raw)), b.config.AllowInsecureHTTP, b.config.CAFile)
	if err != nil {
		return nil, p.ErrForbidden
	}
	t := b.invocation.Task
	return c.Operation(ctx, p.BotOperation{Version: p.BotManagementVersion, Action: args.Action, Alias: args.Alias, Origin: t.Request.Origin, Parent: t.ID, Attempt: t.Attempt})
}
