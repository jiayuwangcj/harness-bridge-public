package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type mutation struct {
	Fingerprint string          `json:"fingerprint"`
	Response    p.AgentResponse `json:"response"`
}

type modelInfo = modelcatalog.Entry

func models(ctx context.Context, c *rpcClient) ([]modelInfo, error) {
	var all []modelInfo
	var cursor *string
	seen := map[string]bool{}
	for len(all) < 1000 {
		var out struct {
			Data   []modelInfo `json:"data"`
			Cursor *string     `json:"nextCursor"`
		}
		if e := c.call(ctx, "model/list", map[string]any{"limit": 100, "cursor": cursor, "includeHidden": false}, &out); e != nil {
			return nil, e
		}
		all = append(all, out.Data...)
		if out.Cursor == nil {
			return all, nil
		}
		if seen[*out.Cursor] {
			return nil, p.ErrUnavailable
		}
		seen[*out.Cursor] = true
		cursor = out.Cursor
	}
	return nil, p.ErrUnavailable
}
func validateModel(ctx context.Context, c *rpcClient, m p.ModelSelection) (p.ModelSelection, error) {
	list, e := models(ctx, c)
	if e != nil {
		return m, e
	}
	return (modelcatalog.Catalog{Models: list}).Select(m, false)
}
func response(v any) (p.AgentResponse, error) {
	raw, e := json.Marshal(v)
	if e != nil || len(raw) > p.MaxPayload {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
}
func (s *Provider) Manage(ctx context.Context, op p.AgentOperation, workspace string) (p.AgentResponse, error) {
	if op.Version != p.AgentVersion || op.ID == "" || op.Origin.Validate() != nil || op.Session == "" || workspace == "" || op.Target.Provider != s.config.ID {
		return p.AgentResponse{}, p.ErrInvalid
	}
	if op.Action == "session_candidates" || op.Action == "session_select" {
		var args struct {
			Cursor string `json:"cursor,omitempty"`
			Choice string `json:"choice,omitempty"`
		}
		d := json.NewDecoder(bytes.NewReader(op.Arguments))
		d.DisallowUnknownFields()
		if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF || len(args.Cursor) > 4096 || len(args.Choice) > 256 {
			return p.AgentResponse{}, p.ErrInvalid
		}
		if op.Action == "session_candidates" {
			return s.sessionCandidates(ctx, op, workspace, args.Cursor)
		}
		if args.Choice == "" {
			return p.AgentResponse{}, p.ErrInvalid
		}
		return s.sessionSelect(ctx, op, workspace, args.Choice)
	}
	if op.Action == "asset" {
		return s.asset(ctx, op, workspace)
	}
	var args struct {
		Model   string `json:"model,omitempty"`
		Effort  string `json:"effort,omitempty"`
		Session string `json:"session,omitempty"`
		Search  string `json:"search,omitempty"`
		Page    int    `json:"page,omitempty"`
		Exact   bool   `json:"exact,omitempty"`
	}
	if len(op.Arguments) > 0 {
		d := json.NewDecoder(bytes.NewReader(op.Arguments))
		d.DisallowUnknownFields()
		if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF {
			return p.AgentResponse{}, p.ErrInvalid
		}
	}
	mutating := op.Action == "bind" || op.Action == "reset" || op.Action == "model" && args.Model != ""
	if mutating {
		l, _ := s.manageLocks.LoadOrStore(binding(op.Origin, op.Session, workspace), new(sync.Mutex))
		lock := l.(*sync.Mutex)
		lock.Lock()
		defer lock.Unlock()
		s.mu.Lock()
		old, ok := s.journal.Mutations[op.ID]
		s.mu.Unlock()
		if ok {
			if old.Fingerprint != p.Fingerprint(op) {
				return p.AgentResponse{}, p.ErrConflict
			}
			return old.Response, nil
		}
	}
	if op.Action == "compact" {
		return response(map[string]string{"message": "暂未开放会话压缩，没有执行操作。"})
	}
	if op.Action == "side" {
		return response(map[string]string{"message": "在已授权群中创建独立话题并使用 topic 绑定工作区；此操作不会 fork 或修改当前任务。"})
	}
	if op.Action == "workspaces" {
		return response(map[string]any{"workspaces": []string{op.Workspace}})
	}
	c, e := s.client(ctx)
	if e != nil {
		return p.AgentResponse{}, e
	}
	if op.Action == "models" {
		list, e := models(ctx, c)
		if e != nil {
			return p.AgentResponse{}, e
		}
		catalog := modelcatalog.Catalog{Version: modelcatalog.Version, Source: "native_catalog", Selectable: true, Models: list}
		if err := catalog.Validate(); err != nil {
			return p.AgentResponse{}, err
		}
		return response(catalog)
	}
	if op.Action == "usage" {
		var limits json.RawMessage
		if c.call(ctx, "account/rateLimits/read", map[string]any{}, &limits) != nil {
			return response(map[string]any{"rate_limits_available": false})
		}
		s.mu.Lock()
		ss := s.boundSession(op.Origin, op.Session, workspace)
		var usage json.RawMessage
		var order int64 = -1
		for _, r := range s.journal.Receipts {
			if r.Session == ss.ID && r.Order > order {
				order = r.Order
				usage = r.Result.Usage
			}
		}
		s.mu.Unlock()
		return response(map[string]any{"rate_limits_available": true, "native": limits, "usage": usage})
	}
	if op.Action == "model" && args.Model != "" {
		list, err := models(ctx, c)
		if err != nil {
			return p.AgentResponse{}, err
		}
		var selected p.ModelSelection
		selected, e = (modelcatalog.Catalog{Models: list}).Select(p.ModelSelection{Model: args.Model, Effort: args.Effort}, args.Exact)
		if e != nil {
			return p.AgentResponse{}, e
		}
		args.Model, args.Effort = selected.Model, selected.Effort
	}
	if op.Action == "status" || op.Action == "model" && args.Model == "" {
		return s.modelStatus(ctx, c, op, workspace)
	}
	var effective p.ModelSelection
	var modelSource string
	if op.Action == "model" && args.Model != "" {
		effective, modelSource = effectiveModel(ctx, c, workspace, p.ModelSelection{Model: args.Model, Effort: args.Effort}, p.ModelSelection{})
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ss := s.boundSession(op.Origin, op.Session, workspace)
	persist := func(v any) (p.AgentResponse, error) {
		out, e := response(v)
		if e != nil {
			return out, e
		}
		s.journal.Mutations[op.ID] = mutation{Fingerprint: p.Fingerprint(op), Response: out}
		return out, s.save()
	}
	busy := func(id string) bool {
		for _, a := range s.active {
			if a.session.ID == id {
				return true
			}
		}
		for _, r := range s.journal.Receipts {
			if r.Session == id && !r.State.Terminal() {
				return true
			}
		}
		return false
	}
	switch op.Action {
	case "model":
		if args.Model != "" {
			previous := ss.Model
			ss.Model = p.ModelSelection{Model: args.Model, Effort: args.Effort}
			out, err := persist(map[string]any{"next_model": ss.Model, "effective_model": effective, "effective_model_source": modelSource, "applies": "next_turn"})
			if err != nil {
				ss.Model = previous
				delete(s.journal.Mutations, op.ID)
			}
			return out, err
		}
		return response(map[string]any{"next_model": ss.Model, "applies": "next_turn"})
	case "sessions":
		var entries []session
		for _, v := range s.journal.Sessions {
			if v.Scope == scope(op.Origin) && v.Workspace == workspace && v.Thread != "" && (args.Search == "" || strings.Contains(v.Thread, args.Search) || strings.Contains(v.ID, args.Search)) {
				entries = append(entries, *v)
			}
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
		page := max(args.Page, 1)
		start := min((page-1)*10, len(entries))
		end := min(start+10, len(entries))
		return response(map[string]any{"sessions": entries[start:end], "page": page, "more": end < len(entries), "scope": "bridge_owned_same_identity_workspace"})
	case "bind":
		var target *session
		for _, v := range s.journal.Sessions {
			if (v.ID == args.Session || v.Thread == args.Session) && v.Scope == scope(op.Origin) && v.Workspace == workspace {
				target = v
				break
			}
		}
		if target == nil {
			return p.AgentResponse{}, p.ErrForbidden
		}
		if busy(ss.ID) || busy(target.ID) {
			return p.AgentResponse{}, p.ErrConflict
		}
		// Management holds the short registry lock while checking native idle;
		// no model invocation is running for these sessions.
		s.mu.Unlock()
		thread, e := readThread(ctx, c, target.Thread)
		s.mu.Lock()
		if e != nil || thread.CWD != workspace || thread.Status.Type == "active" {
			return p.AgentResponse{}, p.ErrConflict
		}
		if busy(ss.ID) || busy(target.ID) {
			return p.AgentResponse{}, p.ErrConflict
		}
		s.journal.Bindings[binding(op.Origin, op.Session, workspace)] = target.ID
		return persist(map[string]any{"session": target.ID, "native_session": target.Thread, "bound": true})
	case "reset":
		if busy(ss.ID) {
			return p.AgentResponse{}, p.ErrConflict
		}
		// Repeating a reset after a lost response must not create another mapping.
		key := binding(op.Origin, op.Session, workspace)
		if ss.State != "new" || ss.Source != "" {
			delete(s.journal.Bindings, key)
			next := s.boundSession(op.Origin, op.Session, workspace)
			next.Model = ss.Model
			ss = next
		}
		return persist(map[string]any{"session": ss.ID, "reset": true, "native_history_retained": true})
	default:
		return p.AgentResponse{}, p.ErrUnsupported
	}
}
