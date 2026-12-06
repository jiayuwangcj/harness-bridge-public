package authorization

import (
	"bytes"
	"context"
	"encoding/json"
	"io"

	auth "github.com/jiayuwangcj/harness-bridge-public/internal/authorization"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type source struct {
	scope  auth.Scope
	client *auth.Client
}

type bound struct {
	source *source
	in     port.Invocation
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var cfg struct {
		Scope     auth.Scope `json:"scope"`
		Socket    string     `json:"socket"`
		Endpoint  string     `json:"endpoint"`
		CAFile    string     `json:"ca_file"`
		TokenFile string     `json:"token_file"`
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&cfg) != nil || d.Decode(new(any)) != io.EOF || !cfg.Scope.Valid() {
		return nil, p.ErrInvalid
	}
	if (cfg.Socket == "") == (cfg.Endpoint == "") || cfg.Socket != "" && (cfg.TokenFile != "" || cfg.CAFile != "") {
		return nil, p.ErrInvalid
	}
	var c *auth.Client
	var err error
	if cfg.Endpoint == "" {
		c, err = auth.NewClient(cfg.Socket)
	} else {
		c, err = auth.NewRemoteClient(cfg.Endpoint, cfg.CAFile, cfg.TokenFile)
	}
	if err != nil {
		return nil, err
	}
	return &source{scope: cfg.Scope, client: c}, nil
}

func (s *source) Bind(in port.Invocation) []port.Tool {
	if !s.scope.Matches(in.Task) || in.Workspace != s.scope.Path {
		return nil
	}
	return []port.Tool{&bound{source: s, in: in}}
}

func (b *bound) Definition() port.ToolDefinition {
	return port.ToolDefinition{
		Name:        "hb_authorization",
		Description: "Request a host-configured operation. List operations with list; call start with its operation name. The host notifies the conversation and directs the operator to the trusted input channel. Passwords never belong in chat, tool arguments, or model output. Use wait to keep the task active until the receipt ends, status for read-only recovery, or cancel while waiting. Authorization applies once to the approved operation.",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"action":{"type":"string","enum":["list","start","wait","status","cancel"]},"operation":{"type":"string","maxLength":128},"id":{"type":"string","maxLength":64}},"required":["action"],"additionalProperties":false}`),
	}
}

func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var request struct {
		Action    string `json:"action"`
		Operation string `json:"operation,omitempty"`
		ID        string `json:"id,omitempty"`
	}
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&request) != nil || d.Decode(new(any)) != io.EOF {
		return nil, p.ErrInvalid
	}
	t := b.in.Task
	req := auth.Request{Action: request.Action, Task: t.ID, Attempt: t.Attempt, Operation: request.Operation, ID: request.ID}
	var out auth.Receipt
	var err error
	if req.Action == "wait" {
		out, err = b.source.client.Wait(ctx, req)
	} else {
		out, err = b.source.client.Request(ctx, req)
	}
	if err != nil {
		return nil, err
	}
	if req.Action == "start" && out.State == "waiting" && out.Worker {
		if err := b.source.client.StartWorker(ctx, req, out); err != nil {
			return nil, err
		}
	}
	if req.Action == "start" && out.State == "waiting" && b.in.Observe != nil {
		phase := "authorization_required"
		if out.Remote {
			phase = "authorization_remote"
		}
		_ = b.in.Observe(p.Result{OutputSource: "system", Phase: phase, Progress: out.ID})
	}
	if req.Action == "wait" && b.in.Observe != nil {
		_ = b.in.Observe(p.Result{OutputSource: "system", Phase: "running"})
	}
	return json.Marshal(struct {
		auth.Receipt
		Task    string `json:"task"`
		Attempt string `json:"attempt"`
	}{out, t.ID, t.Attempt})
}
