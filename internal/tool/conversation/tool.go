package conversation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	api "github.com/jiayuwangcj/harness-bridge-public/internal/conversation"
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
	config Config
	in     port.Invocation
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.TokenFile == "" || len(c.Origins) == 0 {
		return nil, p.ErrInvalid
	}
	if _, e := api.NewClient(c.Endpoint, strings.Repeat("x", 32), c.AllowInsecureHTTP); e != nil {
		return nil, e
	}
	seen := map[p.Origin]bool{}
	for _, o := range c.Origins {
		if o.Validate() != nil || seen[o] {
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
	return port.ToolDefinition{Name: "conversation_card", Description: "Send or update a card in THIS conversation using the frontend's bound bot identity. Use this tool, not feishu_cli, for cards. send takes card {title,text,buttons:[{text,url}]} with optional title/buttons and HTTPS link buttons (no action callbacks). update takes the handle from a successful send and full replacement card. status takes a handle (or operation ID) to read delivery evidence. Handles are opaque; never supply platform message/chat IDs. Only cards created by this tool in the exact same conversation can be updated. delivered means API-confirmed, not user-read. unknown means delivery may have happened: query status and never repeat send/update under a new call. A denied CLI write does not disable this tool or botfather. Do not claim delivery before delivered. Max 12 mutations per task.", Parameters: json.RawMessage(`{"type":"object","properties":{"action":{"type":"string","enum":["send","update","status"]},"handle":{"type":"string"},"card":{"type":"object","properties":{"title":{"type":"string","maxLength":100},"text":{"type":"string","maxLength":4000},"buttons":{"type":"array","maxItems":3,"items":{"type":"object","properties":{"text":{"type":"string"},"url":{"type":"string"}},"required":["text","url"],"additionalProperties":false}}},"required":["text"],"additionalProperties":false}},"required":["action"],"additionalProperties":false}`)}
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var a struct {
		Action string         `json:"action"`
		Handle string         `json:"handle,omitempty"`
		Card   *p.CardContent `json:"card,omitempty"`
	}
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&a) != nil || d.Decode(new(any)) != io.EOF || call.ID == "" {
		return nil, p.ErrInvalid
	}
	t := b.in.Task
	o := p.CardOperation{Version: p.CardVersion, ID: p.Key(t.ID, t.Attempt, call.ID), Parent: t.ID, Attempt: t.Attempt, Origin: t.Request.Origin, Action: a.Action, Handle: a.Handle, Card: a.Card}
	if o.Validate() != nil {
		return nil, p.ErrInvalid
	}
	token, e := privatefile.Read(b.config.TokenFile)
	if e != nil {
		return nil, p.ErrForbidden
	}
	c, e := api.NewClient(b.config.Endpoint, strings.TrimSpace(string(token)), b.config.AllowInsecureHTTP, b.config.CAFile)
	if e != nil {
		return nil, e
	}
	s, e := c.Operation(ctx, o)
	if e != nil {
		if errors.Is(e, p.ErrInvalid) || errors.Is(e, p.ErrForbidden) || errors.Is(e, p.ErrConflict) || errors.Is(e, p.ErrNotFound) {
			return nil, e
		}
		h := o.Handle
		if h == "" {
			h = o.ID
		}
		return json.Marshal(p.CardStatus{Version: p.CardVersion, Operation: o.ID, Handle: h, State: "unknown", ErrorCode: "gateway_unconfirmed_query_operation_do_not_repeat"})
	}
	return json.Marshal(s)
}
