package codex

import (
	"context"
	"encoding/json"
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"sort"
	"strings"
	"sync"
	"time"
)

type sessionOffer struct {
	Scope   string `json:"scope"`
	Thread  string `json:"thread"`
	Session string `json:"session,omitempty"`
	Title   string `json:"title"`
	Expires int64  `json:"expires"`
}

func offerScope(op p.AgentOperation, workspace string) string {
	return p.Key(p.Fingerprint(op.Origin), op.Session, workspace, op.Target.Provider)
}
func (s *Provider) externalSessions(o p.Origin) bool {
	for _, v := range s.config.ExternalSessionOrigins {
		if v == o {
			return true
		}
	}
	return false
}
func nativeTitle(t nativeThread) string {
	title := strings.TrimSpace(t.Name)
	if title == "" {
		title = strings.TrimSpace(t.Preview)
	}
	if title == "" {
		title = "未命名对话"
	}
	return shortText(title, 80)
}
func shortText(v string, n int) string {
	v = strings.Join(strings.Fields(v), " ")
	r := []rune(v)
	if len(r) > n {
		return string(r[:n]) + "…"
	}
	return v
}
func readThreadMetadata(ctx context.Context, c *rpcClient, id string) (nativeThread, error) {
	var out struct {
		Thread nativeThread `json:"thread"`
	}
	e := c.call(ctx, "thread/read", map[string]any{"threadId": id, "includeTurns": false}, &out)
	return out.Thread, e
}

func (s *Provider) sessionCandidates(ctx context.Context, op p.AgentOperation, workspace, cursor string) (p.AgentResponse, error) {
	c, e := s.client(ctx)
	if e != nil {
		return p.AgentResponse{}, e
	}
	s.mu.Lock()
	owned := map[string]session{}
	imports := map[string]session{}
	current := false
	for _, v := range s.journal.Sessions {
		if v.Thread != "" {
			owned[v.Thread] = *v
		}
		if v.Source != "" && v.Scope == scope(op.Origin) && v.Workspace == workspace {
			imports[v.Source] = *v
		}
	}
	if ss := s.journal.Sessions[s.journal.Bindings[binding(op.Origin, op.Session, workspace)]]; ss != nil {
		current = ss.Thread != "" || ss.Source != ""
	}
	s.mu.Unlock()
	external := s.externalSessions(op.Origin)
	if !external {
		hasOwned := false
		for _, v := range owned {
			if v.Scope == scope(op.Origin) && v.Workspace == workspace {
				hasOwned = true
				break
			}
		}
		if !hasOwned {
			return response(p.SessionCandidates{Current: current})
		}
	}
	var out struct {
		Data   []nativeThread `json:"data"`
		Cursor string         `json:"nextCursor"`
	}
	if e = c.call(ctx, "thread/list", map[string]any{"cwd": workspace, "limit": 25, "cursor": cursorOrNil(cursor), "sortKey": "updated_at", "sortDirection": "desc", "sourceKinds": []string{"cli", "vscode", "exec", "appServer"}, "modelProviders": []string{}, "useStateDbOnly": true}, &out); e != nil {
		return p.AgentResponse{}, e
	}
	result := p.SessionCandidates{Current: current, External: external, Cursor: out.Cursor}
	seen := map[string]bool{}
	type offered struct {
		t   nativeThread
		sid string
	}
	var candidates []offered
	for _, t := range out.Data {
		if t.ID == "" || t.CWD != workspace || seen[t.ID] {
			continue
		}
		seen[t.ID] = true
		if v, ok := owned[t.ID]; ok {
			if v.Scope != scope(op.Origin) || v.Workspace != workspace {
				continue
			}
			if v.Title != "" {
				t.Name = v.Title
			}
			candidates = append(candidates, offered{t, v.ID})
			continue
		}
		if v, ok := imports[t.ID]; ok {
			if v.Thread != "" && seen[v.Thread] {
				continue
			}
			if v.Thread != "" {
				seen[v.Thread] = true
				actual, err := readThreadMetadata(ctx, c, v.Thread)
				if err != nil || actual.CWD != workspace {
					continue
				}
				t = actual
			}
			t.Name = "HB · " + v.Title
			candidates = append(candidates, offered{t, v.ID})
			continue
		}
		if external {
			candidates = append(candidates, offered{t, ""})
		}
	}
	// Owned threads absent from the native index (including a pending import)
	// must remain discoverable without creating a new native session.
	if cursor == "" {
		for _, v := range appendOwned(owned, imports) {
			if len(candidates) >= 50 || v.Thread != "" && out.Cursor != "" {
				continue
			}
			if v.Scope != scope(op.Origin) || v.Workspace != workspace || v.Thread == "" && v.Source == "" || seen[v.Thread] || seen[v.Source] {
				continue
			}
			id := v.Thread
			if id == "" {
				id = v.Source
			}
			t, err := readThreadMetadata(ctx, c, id)
			if err != nil || t.CWD != workspace {
				continue
			}
			seen[id] = true
			candidates = append(candidates, offered{t, v.ID})
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].t.UpdatedAt > candidates[j].t.UpdatedAt })
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	for id, v := range s.journal.Offers {
		if v.Expires < now {
			delete(s.journal.Offers, id)
		}
	}
	for _, v := range candidates {
		t := v.t
		choice := p.ID()
		title := nativeTitle(t)
		source := "Codex 历史"
		isOwned := v.sid != ""
		if v.sid != "" {
			source = "HB 会话"
			if ss := s.journal.Sessions[v.sid]; ss != nil && ss.Thread == "" && ss.Source != "" {
				source = "HB 待继承"
				isOwned = false
			}
		}
		var kind string
		_ = json.Unmarshal(t.Source, &kind)
		if kind != "" && v.sid == "" {
			source += " · " + kind
		}
		s.journal.Offers[choice] = sessionOffer{Scope: offerScope(op, workspace), Thread: t.ID, Session: v.sid, Title: title, Expires: now + 3600}
		identity := t.ID
		if v.sid != "" {
			identity = v.sid
		}
		result.Items = append(result.Items, p.SessionCandidate{Key: p.Key("session-candidate", offerScope(op, workspace), identity), Choice: choice, Title: title, Preview: shortText(t.Preview, 220), UpdatedAt: t.UpdatedAt, Source: source, Owned: isOwned, Disabled: t.Status.Type == "active"})
	}
	if e = s.save(); e != nil {
		return p.AgentResponse{}, e
	}
	return response(result)
}
func appendOwned(a, b map[string]session) []session {
	var all []session
	seen := map[string]bool{}
	for _, m := range []map[string]session{a, b} {
		for _, v := range m {
			if !seen[v.ID] {
				seen[v.ID] = true
				all = append(all, v)
			}
		}
	}
	return all
}
func cursorOrNil(c string) any {
	if c == "" {
		return nil
	}
	return c
}

// sessionSelect only changes HB's mapping. Native history is loaded lazily
// before the next new turn; opening a picker never creates a native thread.
func (s *Provider) sessionSelect(ctx context.Context, op p.AgentOperation, workspace, choice string) (p.AgentResponse, error) {
	l, _ := s.manageLocks.LoadOrStore(binding(op.Origin, op.Session, workspace), new(sync.Mutex))
	l.(*sync.Mutex).Lock()
	defer l.(*sync.Mutex).Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.journal.Mutations[op.ID]; ok {
		if old.Fingerprint != p.Fingerprint(op) {
			return p.AgentResponse{}, p.ErrConflict
		}
		return old.Response, nil
	}
	ss := s.journal.Sessions[s.journal.Bindings[binding(op.Origin, op.Session, workspace)]]
	busy := func(v *session) bool {
		if v == nil {
			return false
		}
		for _, a := range s.active {
			if a.session.ID == v.ID {
				return true
			}
		}
		for _, r := range s.journal.Receipts {
			if r.Session == v.ID && !r.State.Terminal() {
				return true
			}
		}
		return v.State == "unknown" || v.State == "creating" || v.State == "importing"
	}
	if busy(ss) {
		return p.AgentResponse{}, p.ErrConflict
	}
	model := s.config.Model
	if ss != nil {
		model = ss.Model
	}
	var target *session
	if choice != "new" {
		offer, ok := s.journal.Offers[choice]
		if !ok || offer.Scope != offerScope(op, workspace) || offer.Expires < time.Now().Unix() {
			return p.AgentResponse{}, p.ErrForbidden
		}
		if offer.Session != "" {
			target = s.journal.Sessions[offer.Session]
			if target == nil || target.Scope != scope(op.Origin) || target.Workspace != workspace {
				return p.AgentResponse{}, p.ErrForbidden
			}
		}
		if target == nil && !s.externalSessions(op.Origin) {
			return p.AgentResponse{}, p.ErrForbidden
		}
		if busy(target) {
			return p.AgentResponse{}, p.ErrConflict
		}
		s.mu.Unlock()
		c, e := s.client(ctx)
		var t nativeThread
		if e == nil {
			t, e = readThreadMetadata(ctx, c, offer.Thread)
		}
		s.mu.Lock()
		if e != nil || t.ID != offer.Thread || t.CWD != workspace || t.Status.Type == "active" || busy(target) || busy(ss) {
			return p.AgentResponse{}, p.ErrConflict
		}
		if target == nil {
			for _, v := range s.journal.Sessions {
				if v.Source == offer.Thread && v.Scope == scope(op.Origin) && v.Workspace == workspace {
					target = v
					break
				}
			}
		}
		if target == nil {
			target = &session{ID: p.Key("codex-session", p.ID()), Scope: scope(op.Origin), Workspace: workspace, Model: model, State: "new", Source: offer.Thread, Title: offer.Title}
			s.journal.Sessions[target.ID] = target
		}
	} else {
		target = &session{ID: p.Key("codex-session", p.ID()), Scope: scope(op.Origin), Workspace: workspace, Model: model, State: "new", Title: "新会话"}
		s.journal.Sessions[target.ID] = target
	}
	if busy(target) {
		return p.AgentResponse{}, p.ErrConflict
	}
	s.journal.Bindings[binding(op.Origin, op.Session, workspace)] = target.ID
	out, e := response(map[string]any{"selected": true, "title": target.Title, "inheritance_pending": target.Source != "" && target.Thread == "", "new": choice == "new"})
	if e != nil {
		return out, e
	}
	s.journal.Mutations[op.ID] = mutation{Fingerprint: p.Fingerprint(op), Response: out}
	return out, s.save()
}

type historyLoadError struct {
	reason string
	cause  error
}

func (e *historyLoadError) Error() string { return "session_history_" + e.reason }
func (e *historyLoadError) Unwrap() error { return e.cause }

func historyLoadFailure(e error) p.Outcome {
	reason := "unavailable"
	var failure *historyLoadError
	if errors.As(e, &failure) {
		reason = failure.reason
	}
	message := map[string]string{
		"too_large":          "历史对话超过当前 32 MiB 原文存档上限，未静默截断。",
		"too_many_pages":     "历史对话超过当前 100 页完整载入上限，未静默截断。",
		"active":             "历史对话仍有未结束活动，暂不能继承。",
		"workspace_mismatch": "历史对话的实际目录与绑定目录不一致，未继承。",
		"empty":              "未读取到可继承的历史轮次。",
		"unavailable":        "历史对话暂时不可读取或无法完整核对。",
	}[reason]
	if message == "" {
		reason = "unavailable"
		message = "历史对话暂时不可读取或无法完整核对。"
	}
	raw, _ := json.Marshal(map[string]string{"text": message + "未创建新原生会话、未提交工程输入。可直接说“新建会话”或用 /inherit new 放弃本次继承，也可重新查看会话改选；失败任务不会自动重跑。"})
	return p.Outcome{State: p.Failed, Result: p.Result{OutputSource: "system", ErrorCode: "session_history_" + reason + "_no_new_input", Output: raw}}
}

func (s *Provider) inheritedHistory(ctx context.Context, c *rpcClient, id, workspace string) (json.RawMessage, error) {
	t, e := readThreadMetadata(ctx, c, id)
	if e != nil {
		return nil, &historyLoadError{reason: "unavailable", cause: e}
	}
	if t.CWD != workspace {
		return nil, &historyLoadError{reason: "workspace_mismatch", cause: p.ErrConflict}
	}
	if t.Status.Type == "active" {
		return nil, &historyLoadError{reason: "active", cause: p.ErrConflict}
	}
	var all []json.RawMessage
	var cursor string
	seen := map[string]bool{}
	total := 0
	for pages := 0; pages < 100; pages++ {
		var out struct {
			Data   []json.RawMessage `json:"data"`
			Cursor string            `json:"nextCursor"`
		}
		if e = c.call(ctx, "thread/turns/list", map[string]any{"threadId": id, "limit": 50, "cursor": cursorOrNil(cursor), "sortDirection": "asc", "itemsView": "full"}, &out); e != nil {
			return nil, e
		}
		for _, raw := range out.Data {
			var turn struct {
				Status string `json:"status"`
			}
			if json.Unmarshal(raw, &turn) != nil {
				return nil, &historyLoadError{reason: "unavailable", cause: p.ErrUnavailable}
			}
			if turn.Status == "inProgress" {
				return nil, &historyLoadError{reason: "active", cause: p.ErrConflict}
			}
			total += len(raw)
			if total > p.MaxContextBytes {
				return nil, &historyLoadError{reason: "too_large", cause: p.ErrInvalid}
			}
			all = append(all, raw)
		}
		if out.Cursor == "" {
			if len(all) == 0 {
				return nil, &historyLoadError{reason: "empty", cause: p.ErrNotFound}
			}
			raw, err := json.Marshal(map[string]any{"source_title": nativeTitle(t), "turns": all})
			if len(raw) > p.MaxContextBytes {
				return nil, &historyLoadError{reason: "too_large", cause: p.ErrInvalid}
			}
			return raw, err
		}
		if seen[out.Cursor] {
			return nil, p.ErrUnavailable
		}
		seen[out.Cursor] = true
		cursor = out.Cursor
	}
	return nil, &historyLoadError{reason: "too_many_pages", cause: p.ErrInvalid}
}
