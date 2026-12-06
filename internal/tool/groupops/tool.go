package groupops

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"

	api "github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Gateway struct {
	Frontend          string `json:"frontend,omitempty"`
	Endpoint          string `json:"endpoint"`
	TokenFile         string `json:"token_file"`
	CAFile            string `json:"ca_file,omitempty"`
	AllowInsecureHTTP bool   `json:"allow_insecure_http,omitempty"`
}
type Config struct {
	Gateway
	Routes []Gateway `json:"routes,omitempty"`
}
type source struct{ config Config }
type bound struct {
	gateway Gateway
	in      port.Invocation
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
		return nil, p.ErrInvalid
	}
	seen := map[string]bool{}
	for _, g := range append([]Gateway{c.Gateway}, c.Routes...) {
		if seen[g.Frontend] || g.TokenFile == "" {
			return nil, p.ErrInvalid
		}
		seen[g.Frontend] = true
		if _, err := api.NewClient(g.Endpoint, strings.Repeat("x", 32), g.AllowInsecureHTTP); err != nil {
			return nil, err
		}
	}
	return &source{c}, nil
}
func (s *source) Bind(in port.Invocation) []port.Tool {
	if in.Task.Request.Parent != "" || in.Task.Request.Origin.Platform != "feishu" {
		return nil
	}
	g := s.config.Gateway
	for _, r := range s.config.Routes {
		if r.Frontend == in.Task.Request.Origin.Frontend {
			g = r
			break
		}
	}
	// Visibility is not an origin grant. The gateway checks the actual parent
	// and exact enrolled origin before accessing any bot credentials.
	return []port.Tool{&bound{g, in}}
}
func (b *bound) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "conversation_group", Description: "Manage Feishu groups directly when the user asks in ordinary chat; no / prefix or management-model routing is required. Uses THIS bot's identity independently of the read-only feishu_cli. get reads a field of THIS group. set changes name, description, or the managed project-information section of announcement (preserves other sections). create takes value=group name and creates a private group containing the authorized user and this bot, with the bot as manager. It does not inherit the current project's directory or history. Group IDs, credentials and user IDs are never tool arguments. status takes the original operation ID to recover/read evidence using a fresh agent; unknown means a mutation may have happened: do not repeat under a new call. created means group exists but local project registration is pending: query status only. Max 12 writes/task. Only claim success after succeeded. Bot permissions do not bypass an explicit project-directory binding.", Parameters: json.RawMessage(`{"type":"object","properties":{"action":{"type":"string","enum":["get","set","create","status"]},"field":{"type":"string","enum":["name","description","announcement"]},"value":{"type":"string","maxLength":4000},"operation":{"type":"string"}},"required":["action"],"additionalProperties":false}`)}
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var a struct {
		Action    string `json:"action"`
		Field     string `json:"field"`
		Value     string `json:"value"`
		Operation string `json:"operation"`
	}
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&a) != nil || d.Decode(new(any)) != io.EOF || call.ID == "" {
		return nil, p.ErrInvalid
	}
	t := b.in.Task
	o := p.GroupOperation{Version: p.GroupVersion, ID: p.Key("group-tool", t.ID, t.Attempt, call.ID), Parent: t.ID, Attempt: t.Attempt, Origin: t.Request.Origin, Action: a.Action, Field: a.Field, Value: a.Value, Operation: a.Operation}
	if o.Validate() != nil {
		return nil, p.ErrInvalid
	}
	token, e := privatefile.Read(b.gateway.TokenFile)
	if e != nil {
		return nil, p.ErrForbidden
	}
	c, e := api.NewClient(b.gateway.Endpoint, strings.TrimSpace(string(token)), b.gateway.AllowInsecureHTTP, b.gateway.CAFile)
	if e != nil {
		return nil, e
	}
	v, e := c.Operation(ctx, o)
	if e != nil {
		if errors.Is(e, p.ErrInvalid) || errors.Is(e, p.ErrForbidden) || errors.Is(e, p.ErrConflict) || errors.Is(e, p.ErrNotFound) {
			return nil, e
		}
		id := o.ID
		if o.Action == "status" {
			id = o.Operation
		}
		v = p.GroupStatus{Version: p.GroupVersion, Operation: id, State: "unknown", ErrorCode: "gateway_unconfirmed_query_original_operation_do_not_repeat"}
	}
	return json.Marshal(v)
}
