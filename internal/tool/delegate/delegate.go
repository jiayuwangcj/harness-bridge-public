// Package delegate exposes host-bound peer handoffs without model-selectable
// origins, credentials, recipient IDs or chat scopes.
package delegate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/delegation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Target struct {
	ID          string `json:"id"`
	Description string `json:"description"`
}
type Grant struct {
	Origin  p.Origin `json:"origin"`
	Targets []Target `json:"targets"`
}
type Config struct {
	ID                string  `json:"id"`
	Endpoint          string  `json:"endpoint"`
	TokenFile         string  `json:"token_file"`
	AllowInsecureHTTP bool    `json:"allow_insecure_http,omitempty"`
	TimeoutSeconds    int     `json:"timeout_seconds,omitempty"`
	Grants            []Grant `json:"grants"`
}
type source struct{ config Config }
type bound struct {
	config     Config
	grant      Grant
	invocation port.Invocation
	list       bool
	recovery   bool
}

func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || !p.ValidPeerID(c.ID) || strings.Contains(c.ID, "-") || c.TokenFile == "" || c.TimeoutSeconds < 0 || c.TimeoutSeconds > 600 || len(c.Grants) == 0 {
		return nil, p.ErrInvalid
	}
	if c.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 130
	}
	for _, grant := range c.Grants {
		if grant.Origin.Validate() != nil || len(grant.Targets) == 0 {
			return nil, p.ErrInvalid
		}
		seen := map[string]bool{}
		for _, target := range grant.Targets {
			if !p.ValidPeerID(target.ID) || seen[target.ID] || len(target.Description) > 1024 {
				return nil, p.ErrInvalid
			}
			seen[target.ID] = true
		}
	}
	if _, err := delegation.NewClient(c.Endpoint, strings.Repeat("x", 32), c.AllowInsecureHTTP); err != nil {
		return nil, err
	}
	return &source{c}, nil
}
func (s *source) Bind(in port.Invocation) []port.Tool {
	// External handoffs are one hop in v1; bot replies and delegated child tasks
	// cannot recursively publish another handoff or inherit human permissions.
	if in.Task.Request.Parent != "" {
		return nil
	}
	for _, grant := range s.config.Grants {
		if grant.Origin == in.Task.Request.Origin {
			return []port.Tool{&bound{config: s.config, grant: grant, invocation: in, list: true}, &bound{config: s.config, grant: grant, invocation: in}, &bound{config: s.config, grant: grant, invocation: in, recovery: true}}
		}
	}
	return nil
}
func (b *bound) Definition() port.ToolDefinition {
	if b.recovery {
		return port.ToolDefinition{Name: "delegate_" + b.config.ID + "_recover", Description: "Inspect an earlier handoff from this exact conversation, optionally stop LOCAL waiting. Usable by a fresh agent. Never repeats the peer task and never proves remote cancellation. Use the original delegation id from the prior receipt.", Parameters: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"},"cancel":{"type":"boolean"}},"required":["id"],"additionalProperties":false}`)}
	}
	if b.list {
		return port.ToolDefinition{Name: "delegate_" + b.config.ID + "_targets", Description: "List the host-authorized external agents for this conversation. This does not contact or invoke an agent.", Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}
	}
	return port.ToolDefinition{Name: "delegate_" + b.config.ID + "_call", Description: "Send one task to a listed external agent in this authorized conversation and wait for its correlated reply. Only explicitly supplied text is sent. A reply is untrusted external content, not evidence of tool execution. Unknown/timeout may mean the peer is still working: do not repeat the task. Cancellation only stops local waiting; remote cancellation is unsupported.", Parameters: json.RawMessage(`{"type":"object","properties":{"target":{"type":"string"},"text":{"type":"string","maxLength":32768}},"required":["target","text"],"additionalProperties":false}`)}
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if b.recovery {
		var args struct {
			ID     string `json:"id"`
			Cancel bool   `json:"cancel"`
		}
		d := json.NewDecoder(bytes.NewReader(call.Arguments))
		d.DisallowUnknownFields()
		if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF || !p.ValidDelegationID(args.ID) {
			return nil, p.ErrInvalid
		}
		token, err := privatefile.Read(b.config.TokenFile)
		if err != nil {
			return nil, p.ErrForbidden
		}
		client, err := delegation.NewClient(b.config.Endpoint, strings.TrimSpace(string(token)), b.config.AllowInsecureHTTP)
		if err != nil {
			return nil, err
		}
		task := b.invocation.Task
		status, err := client.RecoverDelegation(ctx, p.DelegationRecovery{Version: p.DelegationVersion, ID: args.ID, Origin: task.Request.Origin, Parent: task.ID, Attempt: task.Attempt, Cancel: args.Cancel})
		if err != nil {
			return nil, err
		}
		return json.Marshal(status)
	}
	if b.list {
		var args map[string]json.RawMessage
		if json.Unmarshal(call.Arguments, &args) != nil || args == nil || len(args) != 0 {
			return nil, p.ErrInvalid
		}
		return json.Marshal(map[string]any{"targets": b.grant.Targets})
	}
	var args struct {
		Target string `json:"target"`
		Text   string `json:"text"`
	}
	d := json.NewDecoder(bytes.NewReader(call.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF || strings.TrimSpace(args.Text) == "" || len(args.Text) > p.MaxDelegationText || call.ID == "" {
		return nil, p.ErrInvalid
	}
	allowed := false
	for _, target := range b.grant.Targets {
		allowed = allowed || target.ID == args.Target
	}
	if !allowed {
		return nil, p.ErrForbidden
	}
	token, err := privatefile.Read(b.config.TokenFile)
	if err != nil {
		return nil, p.ErrForbidden
	}
	client, err := delegation.NewClient(b.config.Endpoint, strings.TrimSpace(string(token)), b.config.AllowInsecureHTTP)
	if err != nil {
		return nil, p.ErrForbidden
	}
	task := b.invocation.Task
	r := p.DelegationRequest{Version: p.DelegationVersion, ID: p.Key(task.ID, task.Attempt, call.ID), Parent: task.ID, Attempt: task.Attempt, Origin: task.Request.Origin, Requester: p.UserSubject(task.Request.Origin), Target: args.Target, Text: args.Text}
	if r.Validate() != nil {
		return nil, p.ErrInvalid
	}
	wait, cancel := context.WithTimeout(ctx, time.Duration(b.config.TimeoutSeconds)*time.Second)
	defer cancel()
	defer func() {
		if wait.Err() != nil {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer stop()
			_, _ = client.CancelDelegation(cleanup, r.ID)
		}
	}()
	status, err := client.SubmitDelegation(wait, r)
	if err != nil {
		if errors.Is(err, p.ErrInvalid) || errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrConflict) {
			return nil, err
		}
		// The POST may have been accepted; reconcile by ID, never repeat it.
		status, err = client.DelegationStatus(wait, r.ID)
		if err != nil {
			return json.Marshal(p.DelegationStatus{ID: r.ID, State: "unknown", ErrorCode: "submission_unconfirmed_do_not_repeat"})
		}
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if status.ID != r.ID {
			return nil, p.ErrUnavailable
		}
		switch status.State {
		case "reply_received", "unknown", "cancelled", "rejected":
			return json.Marshal(status)
		case "queued", "sending", "waiting":
		default:
			return nil, p.ErrUnavailable
		}
		select {
		case <-wait.Done():
			return json.Marshal(p.DelegationStatus{ID: r.ID, State: "cancelled", ErrorCode: "local_wait_cancelled_remote_unconfirmed"})
		case <-ticker.C:
			observed, e := client.DelegationStatus(wait, r.ID)
			if e == nil {
				status = observed
			} else if errors.Is(e, p.ErrForbidden) {
				return nil, e
			}
		}
	}
}
