// Package echo is a deterministic example compute provider, not a model adapter.
package echo

import (
	"context"
	"encoding/json"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Provider struct{ ID string }

func New(options []byte) (port.Provider, error) {
	var config struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(options, &config); err != nil || config.ID == "" {
		return nil, p.ErrInvalid
	}
	return &Provider{ID: config.ID}, nil
}
func (e *Provider) Descriptor() p.Provider {
	return p.Provider{ID: e.ID, Capabilities: []p.Capability{{ID: "demo.echo.v1", Kind: "compute", Controls: []string{"cancel"}, InputSchema: json.RawMessage(`{"type":"object"}`)}}}
}
func (e *Provider) Execute(ctx context.Context, i port.Invocation) (p.Outcome, error) {
	if err := ctx.Err(); err != nil {
		return p.Outcome{State: p.Cancelled, Result: p.Result{ErrorCode: "cancelled_before_compute"}}, nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(i.Task.Request.Input, &object); err != nil || object == nil {
		return p.Outcome{State: p.Failed, Result: p.Result{ErrorCode: "invalid_input"}}, nil
	}
	return p.Outcome{State: p.Succeeded, Result: p.Result{OutputSource: "system", Output: json.RawMessage(i.Task.Request.Input)}}, nil
}
func (e *Provider) Control(_ context.Context, _ port.Invocation, c p.Control) error {
	if c.Kind != "cancel" {
		return p.ErrUnsupported
	}
	return nil
}
