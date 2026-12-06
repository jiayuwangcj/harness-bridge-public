package claudecode

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type evidence struct {
	Version     string    `json:"version"`
	Task        string    `json:"task"`
	Attempt     string    `json:"attempt"`
	Fingerprint string    `json:"fingerprint"`
	Workspace   string    `json:"workspace"`
	Session     string    `json:"session"`
	Run         string    `json:"run"`
	Outcome     p.Outcome `json:"outcome"`
}

func (s *Provider) readEvidence(r receipt, workspace string) (evidence, error) {
	var v evidence
	raw, e := privatefile.ReadLimited(s.evidencePath(r), p.MaxPayload*2)
	if e != nil {
		return v, p.ErrUnavailable
	}
	if decode(raw, &v) != nil || v.Version != Version || v.Task != r.Task || v.Attempt != r.Attempt || v.Fingerprint != r.Fingerprint || v.Workspace != workspace || v.Session != r.Session || v.Run != r.Run || !v.Outcome.State.Terminal() || v.Outcome.Result.NativeSession != r.Session || v.Outcome.Result.NativeRun != r.Run || v.Outcome.Result.Validate() != nil {
		return v, p.ErrConflict
	}
	return v, nil
}
func (s *Provider) commitOutcome(r receipt, out p.Outcome) (p.Outcome, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.update(func(j *journal) error {
		v := j.Receipts[r.Task]
		if v.Attempt != r.Attempt || v.Fingerprint != r.Fingerprint {
			return p.ErrConflict
		}
		if v.Outcome != nil {
			if p.Fingerprint(*v.Outcome) != p.Fingerprint(out) {
				return p.ErrConflict
			}
			return nil
		}
		v.Phase = "terminal"
		v.Outcome = &out
		j.Receipts[r.Task] = v
		if out.Result.NativeSession != "" {
			ss := j.Sessions[r.Scope]
			ss.Started = true
			j.Sessions[r.Scope] = ss
		}
		return nil
	}); e != nil {
		return p.Outcome{}, e
	}
	return out, nil
}

// Recovery only reads the original journal/proof. No CLI, key, model query,
// session resume, user input or tool call is needed to inspect an old task.
func (s *Provider) Reconcile(_ context.Context, in port.Invocation) (p.Outcome, error) {
	if e := s.validate(in); e != nil {
		return p.Outcome{}, e
	}
	leave, err := s.claimTask(in.Task.ID)
	if err != nil {
		return p.Outcome{}, err
	}
	defer leave()
	return s.reconcile(in)
}
func (s *Provider) reconcile(in port.Invocation) (p.Outcome, error) {
	s.mu.Lock()
	r, ok := s.journal.Receipts[in.Task.ID]
	active := s.active[in.Task.ID] != nil
	s.mu.Unlock()
	if !ok {
		return p.Outcome{}, p.ErrNotFound
	}
	if r.Attempt != in.Task.Attempt || r.Fingerprint != p.Fingerprint(in.Task.Request) || r.Scope != scope(in.Task.Request, in.Workspace) {
		return p.Outcome{}, p.ErrForbidden
	}
	if active {
		return p.Outcome{}, p.ErrConflict
	}
	if r.Outcome != nil {
		return *r.Outcome, nil
	}
	if r.Phase == "preparing" {
		return s.commitOutcome(r, p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "claude_preparation_interrupted_no_input"}})
	}
	v, e := s.readEvidence(r, in.Workspace)
	if e != nil {
		return p.Outcome{}, e
	}
	return s.commitOutcome(r, v.Outcome)
}
func response(v any) (p.AgentResponse, error) {
	b, e := json.Marshal(v)
	if e != nil || len(b) > p.MaxPayload {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	return p.AgentResponse{Version: p.AgentVersion, Data: b}, nil
}
func (s *Provider) Manage(ctx context.Context, op p.AgentOperation, workspace string) (p.AgentResponse, error) {
	if op.Version != p.AgentVersion || op.ID == "" || op.Origin.Validate() != nil || op.Session == "" || !filepath.IsAbs(workspace) || op.Target.Provider != s.config.ID || op.Target.Capability != Capability {
		return p.AgentResponse{}, p.ErrForbidden
	}
	var args struct {
		Model   string `json:"model,omitempty"`
		Effort  string `json:"effort,omitempty"`
		Session string `json:"session,omitempty"`
		Choice  string `json:"choice,omitempty"`
		Cursor  string `json:"cursor,omitempty"`
		Search  string `json:"search,omitempty"`
		Page    int    `json:"page,omitempty"`
		Exact   bool   `json:"exact,omitempty"`
	}
	if len(op.Arguments) > 0 && decode(op.Arguments, &args) != nil {
		return p.AgentResponse{}, p.ErrInvalid
	}
	r := p.Request{Origin: op.Origin, Target: op.Target, Workspace: op.Workspace, Session: op.Session}
	key := scope(r, workspace)
	if op.Action == "usage" {
		s.mu.Lock()
		if s.lock == nil {
			s.mu.Unlock()
			return p.AgentResponse{}, p.ErrUnavailable
		}
		latest := receipt{Order: -1}
		for _, v := range s.journal.Receipts {
			if v.Scope == key && v.Order >= latest.Order {
				latest = v
			}
		}
		var usage json.RawMessage
		if latest.Outcome != nil {
			usage = append(json.RawMessage(nil), latest.Outcome.Result.Usage...)
		}
		s.mu.Unlock()
		data := map[string]any{"usage": usage, "rate_limits_available": false}
		// Network reads must never hold the session/control mutex.
		if s.balance != nil {
			data["balance"] = s.balance.ReadBalance(ctx)
		}
		return response(data)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lock == nil {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	ss, exists := s.journal.Sessions[key]
	if !exists {
		ss = session{Scope: key, Workspace: workspace}
	}
	nextModel := ss.Model
	if nextModel.Model == "" {
		nextModel = s.config.Model
	}
	busy := func() bool {
		for _, a := range s.active {
			if scope(a.in.Task.Request, a.in.Workspace) == key {
				return true
			}
		}
		for _, v := range s.journal.Receipts {
			if v.Scope == key && v.Outcome == nil {
				return true
			}
		}
		return false
	}
	latest := receipt{Order: -1}
	for _, v := range s.journal.Receipts {
		if v.Scope == key && v.Order >= latest.Order {
			latest = v
		}
	}
	mutating := op.Action == "reset" || op.Action == "model" && args.Model != "" || op.Action == "session_select"
	fp := p.Key(p.Fingerprint(op), workspace)
	if mutating {
		if old, ok := s.journal.Mutations[op.ID]; ok {
			if old.Fingerprint != fp {
				return p.AgentResponse{}, p.ErrConflict
			}
			return old.Response, nil
		}
	}
	persist := func(v any) (p.AgentResponse, error) {
		out, e := response(v)
		if e != nil {
			return out, e
		}
		e = s.update(func(j *journal) error {
			j.Sessions[key] = ss
			j.Mutations[op.ID] = mutation{Fingerprint: fp, Response: out}
			return nil
		})
		return out, e
	}
	switch op.Action {
	case "compact_info":
		return response(map[string]any{"supported": true, "available": ss.Started && ss.ID != "", "input": map[string]string{"text": "/compact", "operation": "compact"}})
	case "status":
		phase := "idle"
		if busy() {
			phase = "requires_reconciliation"
			for _, a := range s.active {
				if scope(a.in.Task.Request, a.in.Workspace) == key {
					phase = "running"
				}
			}
		}
		actual := ""
		if latest.Outcome != nil {
			actual = latest.Outcome.Result.Model
		}
		return response(map[string]any{"session": ss.ID, "native_session": ss.ID, "workspace": op.Workspace, "path": workspace, "phase": phase, "next_model": nextModel, "effective_model": nextModel, "effective_model_source": "configured", "last_actual_model": actual, "permission_mode": "bypassPermissions", "controls": []string{"cancel"}, "native_version": runtimeVersion(s.config.Runtime), "runtime": s.config.Runtime})
	case "models":
		return response(s.modelCatalog())
	case "model":
		if args.Model == "" {
			return response(map[string]any{"next_model": nextModel, "applies": "next_turn"})
		}
		selected, err := s.modelCatalog().Select(p.ModelSelection{Model: args.Model, Effort: args.Effort}, args.Exact)
		if err != nil {
			return p.AgentResponse{}, err
		}
		if ss.ID == "" {
			ss.ID = uuid()
		}
		ss.Model = selected
		nextModel = ss.Model
		return persist(map[string]any{"next_model": nextModel, "applies": "next_turn"})
	case "workspaces":
		return response(map[string]any{"workspaces": []string{op.Workspace}})
	case "sessions":
		items := []map[string]any{}
		if exists && ss.Started && (args.Search == "" || strings.Contains(ss.ID, args.Search)) {
			items = append(items, map[string]any{"session": ss.ID, "native_session": ss.ID, "workspace": op.Workspace, "path": workspace})
		}
		return response(map[string]any{"sessions": items, "scope": "bridge_owned_exact_origin_target_session_workspace", "more": false})
	case "session_candidates":
		// Native histories are isolated per full scope. External Claude/Codex/DSH
		// sessions are not silently imported or accepted as authority by raw ID.
		return response(p.SessionCandidates{Items: []p.SessionCandidate{}, Current: exists && ss.Started, External: false})
	case "reset", "session_select":
		if op.Action == "session_select" && args.Choice != "new" {
			return p.AgentResponse{}, p.ErrUnsupported
		}
		if busy() {
			return p.AgentResponse{}, p.ErrConflict
		}
		ss = session{ID: uuid(), Scope: key, Workspace: workspace, Model: ss.Model}
		return persist(map[string]any{"session": ss.ID, "reset": true, "native_history_retained": true})
	default:
		return p.AgentResponse{}, p.ErrUnsupported
	}
}
