package codex

import (
	"context"
	"encoding/json"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// Resolve missing settings from native evidence, without resuming a thread or
// changing an explicit selection. Configuration reads are cwd-aware and decode
// only model fields; private configuration must not enter management responses.
func effectiveModel(ctx context.Context, c *rpcClient, workspace string, selected, native p.ModelSelection) (p.ModelSelection, string) {
	source := "unavailable"
	if selected.Effort != "" {
		source = "configured"
	}
	if selected.Model != "" && selected.Effort != "" {
		return selected, "configured"
	}
	if native.Model != "" && (selected.Model == "" || selected.Model == native.Model) {
		if selected.Model == "" {
			selected.Model = native.Model
		}
		if selected.Effort == "" {
			selected.Effort = native.Effort
			if selected.Effort != "" {
				source = "native_session"
			}
		}
		if selected.Model != "" && selected.Effort != "" {
			return selected, source
		}
	}
	var out struct {
		Config *struct {
			Model  string `json:"model"`
			Effort string `json:"model_reasoning_effort"`
		} `json:"config"`
	}
	if c.call(ctx, "config/read", map[string]any{"cwd": workspace, "includeLayers": false}, &out) != nil || out.Config == nil {
		return selected, source
	}
	if selected.Model == "" {
		selected.Model = out.Config.Model
	}
	if selected.Effort == "" {
		selected.Effort = out.Config.Effort
		if selected.Effort != "" {
			source = "native_config"
		}
	}
	if selected.Model != "" && selected.Effort != "" {
		return selected, source
	}
	list, err := models(ctx, c)
	if err != nil {
		return selected, source
	}
	for _, m := range list {
		if selected.Model == m.Model || selected.Model == "" && m.Default {
			selected.Model = m.Model
			if selected.Effort == "" {
				selected.Effort = m.DefaultEffort
				if selected.Effort != "" {
					source = "model_default"
				}
			}
			return selected, source
		}
	}
	return selected, source
}

func (s *Provider) modelStatus(ctx context.Context, c *rpcClient, op p.AgentOperation, workspace string) (p.AgentResponse, error) {
	s.mu.Lock()
	ss := *s.boundSession(op.Origin, op.Session, workspace)
	actual, phase := "", "idle"
	var usage json.RawMessage
	latest := int64(-1)
	for _, r := range s.journal.Receipts {
		if r.Session == ss.ID && r.Order > latest {
			latest = r.Order
			actual = r.Result.Model
			usage = append(json.RawMessage(nil), r.Result.Usage...)
		}
	}
	for _, a := range s.active {
		if a.session.ID != ss.ID {
			continue
		}
		a.mu.Lock()
		phase = a.phase
		a.mu.Unlock()
		if phase == "" {
			phase = "preparing"
		}
		if r := s.journal.Receipts[a.in.Task.ID]; r != nil {
			actual = r.Result.Model
		}
	}
	s.mu.Unlock()
	// An unavailable optional read must not block cancellation or hold the
	// session mutex. Its result says unknown, rather than inventing a default.
	effective, source := effectiveModel(ctx, c, workspace, ss.Model, ss.NativeModel)
	protocol := s.nativeUserAgent
	if protocol == "" {
		protocol = "app-server"
	}
	return response(map[string]any{"session_title": ss.Title, "session": ss.ID, "native_session": ss.Thread, "workspace": op.Workspace, "path": workspace, "next_model": ss.Model, "effective_model": effective, "effective_model_source": source, "running_model": actual, "phase": phase, "sandbox": s.config.Sandbox, "approval_policy": "never", "usage": usage, "protocol_version": protocol, "applies": "next_turn"})
}
