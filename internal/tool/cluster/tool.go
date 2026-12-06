// Package cluster exposes authorized coordinator facts to a root management
// agent through the existing authenticated peer client, without extra secrets.
package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Config struct {
	Origins []p.Origin `json:"origins"`
}
type source struct{ config Config }
type bound struct {
	in        port.Invocation
	inspector port.ClusterInspector
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || len(c.Origins) == 0 {
		return nil, p.ErrInvalid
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
	inspector, ok := in.Peers.(port.ClusterInspector)
	if !ok {
		return nil
	}
	for _, o := range s.config.Origins {
		if o == in.Task.Request.Origin {
			return []port.Tool{&bound{in, inspector}}
		}
	}
	return nil
}
func (b *bound) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "hb_cluster", Description: "Read the current HB cluster snapshot: all registered nodes and heartbeat freshness, providers, authorized workspaces, scheduler resource allocations and workspace locks, active/recent task metadata and frontend delivery backlog. Use this for the ENTIRE HB cluster rather than current-session ps. Heartbeat freshness is not proof of provider readiness; resource allocations are scheduler units, not measured CPU/RAM. It excludes chat text, native sessions and credentials. This is read-only and may safely be queried again by a new management agent after failure. It never retries engineering work, releases locks or stops another bot. Host binds identity and active root parent; arguments cannot select another origin or task.", Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var args struct{}
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	raw := bytes.TrimSpace(call.Arguments)
	if call.ID == "" || len(raw) == 0 || raw[0] != '{' || d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF {
		return nil, p.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	t := b.in.Task
	v, err := b.inspector.InspectCluster(ctx, p.ClusterOperation{Version: p.ClusterVersion, ID: p.Key("cluster-status", t.ID, t.Attempt, call.ID), Origin: t.Request.Origin, Parent: t.ID, Attempt: t.Attempt})
	if err != nil {
		return nil, err
	}
	if v.Version != p.ClusterVersion {
		return nil, p.ErrUnavailable
	}
	return json.Marshal(v)
}
