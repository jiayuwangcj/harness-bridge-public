package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	"path/filepath"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

func pickerFixture(t *testing.T) (*Frontend, *managedClient, *int) {
	t.Helper()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.SessionPicker = true
	c.CardActions = true
	cl := &managedClient{}
	selections := new(int)
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		var v any
		switch op.Action {
		case "session_candidates":
			v = p.SessionCandidates{External: true, Items: []p.SessionCandidate{{Choice: "opaque-first", Title: "修复构建", Preview: "先看编译日志", Source: "Codex 历史 · cli", UpdatedAt: 1700000000}, {Choice: "opaque-second", Title: "数据库连接", Preview: "查看连接配置", Source: "HB 会话", Owned: true, UpdatedAt: 1699999999}}}
		case "session_busy":
			v = map[string]bool{"busy": false}
		case "session_select":
			*selections++
			v = map[string]bool{"selected": true}
		default:
			return p.AgentResponse{}, p.ErrUnsupported
		}
		raw, _ := json.Marshal(v)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	f, e := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = f.Close() })
	f.selectionSender = func(_ context.Context, anchor, message, uuid string, thread bool, raw string) (string, error) {
		if anchor == "" || len(uuid) != 32 || !json.Valid([]byte(raw)) {
			t.Error("bad card contract")
		}
		if message != "" {
			return message, nil
		}
		return "picker-message", nil
	}
	return f, cl, selections
}
func currentPrompt(t *testing.T, f *Frontend) (string, sessionPrompt) {
	t.Helper()
	var id, raw string
	if e := f.db.QueryRow("SELECT id,data FROM hb_feishu_session_prompts ORDER BY rowid DESC LIMIT 1").Scan(&id, &raw); e != nil {
		t.Fatal(e)
	}
	var v sessionPrompt
	_ = json.Unmarshal([]byte(raw), &v)
	return id, v
}

func TestNewSessionWorksWithoutPendingPickerAfterCompletedSelection(t *testing.T) {
	f, cl, calls := pickerFixture(t)
	ctx := t.Context()
	// A completed selection may have failed when its history was loaded later.
	in, e := f.Normalize(managementEvent(t, "new-after-failure", "新建会话"))
	if e != nil {
		t.Fatal(e)
	}
	_, _ = f.db.Exec("INSERT INTO hb_feishu_session_decisions(scope,prompt,state) VALUES(?,'','ready')", sessionScope(in.Request))
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "inherit", Argument: "new"}}}, nil
	})
	_ = f.Accept(ctx, managementEvent(t, "new-after-failure", "新建会话"))
	if e = f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if *calls != 1 || cl.submissions != 0 {
		t.Fatal("new session required a picker or replayed engineering work")
	}
	var pending, prompts int
	_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_ingress WHERE done=0").Scan(&pending)
	_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_session_prompts").Scan(&prompts)
	if pending != 0 || prompts != 0 {
		t.Fatal("unnecessary picker or unfinished management")
	}
}

func TestNewSessionWithoutPickerRefusesBusyAndUnboundContexts(t *testing.T) {
	for _, mode := range []string{"busy", "unbound"} {
		t.Run(mode, func(t *testing.T) {
			f, cl, calls := pickerFixture(t)
			base := cl.manage
			cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
				if op.Action == "session_busy" {
					return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":true}`)}, nil
				}
				return base(op)
			}
			in, _ := f.Normalize(event(t, "fresh", "新会话"))
			if mode == "unbound" {
				in.Request.WorkspacePath = ""
			}
			if e := f.chooseSessionText(t.Context(), "fresh-operation", in, "new"); e != nil {
				t.Fatal(e)
			}
			if *calls != 0 || cl.submissions != 0 {
				t.Fatal("new session bypassed activity or binding checks")
			}
		})
	}
}

func TestExplicitNewSessionWorksWithPickerDisabled(t *testing.T) {
	f, cl, calls := pickerFixture(t)
	f.config.SessionPicker = false
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "inherit", Argument: "new"}}}, nil
	})
	_ = f.Accept(t.Context(), managementEvent(t, "new-without-ui", "创建一个新会话"))
	if e := f.DialogueOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if *calls != 1 || cl.submissions != 0 {
		t.Fatal("new conversation depended on optional picker UI")
	}
}
func pickerClick(t *testing.T, f *Frontend, pid, choice, eid string) *callback.CardActionTriggerEvent {
	t.Helper()
	o := f.config.Routes[0].Origin
	raw, _ := json.Marshal(map[string]any{"header": map[string]string{"app_id": o.App, "tenant_key": o.Tenant, "event_id": eid}, "event": map[string]any{"operator": map[string]string{"tenant_key": o.Tenant, "open_id": o.Actor}, "context": map[string]string{"open_chat_id": o.Chat, "open_message_id": "picker-message"}, "action": map[string]any{"value": map[string]string{"hb_action": "session_choice", "prompt": pid, "choice": choice}}}})
	var e callback.CardActionTriggerEvent
	if json.Unmarshal(raw, &e) != nil {
		t.Fatal("callback fixture")
	}
	return &e
}
func TestSessionPickerWaitsForButtonsThenSubmitsExactlyOnce(t *testing.T) {
	f, cl, selections := pickerFixture(t)
	ctx := t.Context()
	if e := f.Accept(ctx, event(t, "pending-work", "检查工程构建")); e != nil {
		t.Fatal(e)
	}
	if e := f.SubmitOnce(ctx); e != nil || cl.submissions != 0 {
		t.Fatal("task admitted before selection", e)
	}
	pid, prompt := currentPrompt(t, f)
	rendered := renderSessionPicker(pid, prompt, "waiting", true)
	for _, part := range []string{"修复构建", "数据库连接", "2023-11", "新建会话"} {
		if !strings.Contains(rendered, part) {
			t.Fatal("unrecognizable history card", part)
		}
	}
	if strings.Contains(rendered, "opaque-first") {
		t.Fatal("native offer leaked into card values")
	}
	var card any
	if err := json.Unmarshal([]byte(rendered), &card); err != nil {
		t.Fatal(err)
	}
	choices := map[string]string{}
	var walk func(any)
	walk = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			if v["tag"] == "button" {
				if value, ok := v["value"].(map[string]any); ok && value["hb_action"] == "session_choice" {
					choices[fmt.Sprint(value["choice"])] = fmt.Sprint(value["prompt"])
				}
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(card)
	for i := range prompt.Items {
		if choices[fmt.Sprint(i+1)] != pid {
			t.Fatal("session summary button targets a different choice")
		}
	}
	if e := f.SessionUIOnce(ctx); e != nil {
		t.Fatal(e)
	}
	cb := pickerClick(t, f, pid, "2", "choose-history")
	if _, e := f.AcceptCard(ctx, cb); e != nil {
		t.Fatal(e)
	}
	if *selections != 0 {
		t.Fatal("callback performed synchronous provider work")
	}
	if _, e := f.AcceptCard(ctx, cb); e != nil {
		t.Fatal(e)
	}
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if e := f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if *selections != 1 || cl.submissions != 1 {
		t.Fatal("duplicated choice or task")
	}
	// Reopening preserves the actual decision and does not create another picker.
	c := f.config
	f.Close()
	other, e := Open(ctx, c, cl, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer other.Close()
	in, e := other.Normalize(event(t, "next-work", "继续"))
	if e != nil {
		t.Fatal(e)
	}
	waiting, e := other.ensureSessionSelection(ctx, "next-work", in, false)
	if e != nil || waiting {
		t.Fatal("lost saved decision", e)
	}
	var count int
	_ = other.db.QueryRow("SELECT count(*) FROM hb_feishu_session_prompts").Scan(&count)
	if count != 1 {
		t.Fatal("repeated session discovery")
	}
}
func TestSessionPickerRejectsForeignStaleExpiredAndInvalidCallbacks(t *testing.T) {
	for _, kind := range []string{"actor", "tenant", "chat", "message", "directory", "expired", "invalid-choice"} {
		t.Run(kind, func(t *testing.T) {
			f, _, calls := pickerFixture(t)
			ctx := t.Context()
			_ = f.Accept(ctx, event(t, "work", "工程任务"))
			_ = f.SubmitOnce(ctx)
			_ = f.SessionUIOnce(ctx)
			pid, _ := currentPrompt(t, f)
			cb := pickerClick(t, f, pid, "1", "bad-callback")
			switch kind {
			case "actor":
				cb.Event.Operator.OpenID = "foreign"
			case "tenant":
				cb.Event.Operator.TenantKey = new("foreign")
			case "chat":
				cb.Event.Context.OpenChatID = "foreign"
			case "message":
				cb.Event.Context.OpenMessageID = "foreign"
			case "directory":
				r := f.config.Routes[0]
				f.workspaceBindings.Store(workspaceKey(r.Origin, r.Target), p.WorkspaceBinding{Workspace: r.Workspace, Path: "/changed-path"})
			case "expired":
				_, _ = f.db.Exec("UPDATE hb_feishu_session_prompts SET expires=?", time.Now().Add(-time.Hour).Unix())
			case "invalid-choice":
				cb.Event.Action.Value["choice"] = "99"
			}
			_, _ = f.AcceptCard(ctx, cb)
			if e := f.SessionChoiceOnce(ctx); e != nil {
				t.Fatal(e)
			}
			if *calls != 0 {
				t.Fatal("untrusted selection reached provider")
			}
		})
	}
}
func TestSessionPickerPaginationIsMetadataOnlyAndRemembersNew(t *testing.T) {
	f, cl, calls := pickerFixture(t)
	ctx := t.Context()
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action != "session_candidates" {
			return base(op)
		}
		var items []p.SessionCandidate
		for i := 1; i <= 7; i++ {
			items = append(items, p.SessionCandidate{Choice: fmt.Sprint("opaque-", i), Title: fmt.Sprint("历史 ", i), Source: "Codex"})
		}
		raw, _ := json.Marshal(p.SessionCandidates{Items: items})
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	_ = f.Accept(ctx, event(t, "work", "任务"))
	_ = f.SubmitOnce(ctx)
	_ = f.SessionUIOnce(ctx)
	pid, _ := currentPrompt(t, f)
	_, _ = f.AcceptCard(ctx, pickerClick(t, f, pid, "next", "page-next"))
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	_, prompt := currentPrompt(t, f)
	raw := renderSessionPicker(pid, prompt, "waiting", true)
	if prompt.Page != 1 || !strings.Contains(raw, "历史 6") || strings.Contains(raw, "历史 1") || *calls != 0 {
		t.Fatal("page selection mutated a session")
	}
	_, _ = f.AcceptCard(ctx, pickerClick(t, f, pid, "new", "choose-new"))
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if *calls != 1 {
		t.Fatal("new selection not saved")
	}
}
func TestSessionPickerUnknownSelectionBlocksAutomaticResubmission(t *testing.T) {
	f, cl, calls := pickerFixture(t)
	ctx := t.Context()
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "session_select" {
			*calls++
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return base(op)
	}
	_ = f.Accept(ctx, event(t, "work", "任务"))
	_ = f.SubmitOnce(ctx)
	_ = f.SessionUIOnce(ctx)
	pid, _ := currentPrompt(t, f)
	_, _ = f.AcceptCard(ctx, pickerClick(t, f, pid, "1", "choose-unknown"))
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	for range 3 {
		if e := f.SubmitOnce(ctx); e != nil {
			t.Fatal(e)
		}
		if e := f.SessionChoiceOnce(ctx); e != nil {
			t.Fatal(e)
		}
	}
	if *calls != 1 || cl.submissions != 0 {
		t.Fatal("unconfirmed selection replayed or task admitted")
	}
}
func TestSessionPickerWaitingOriginDoesNotBlockOtherUsers(t *testing.T) {
	f, cl, _ := pickerFixture(t)
	ctx := t.Context()
	second := f.config.Routes[0]
	second.Origin.Chat = "another-chat"
	second.Origin.Actor = "another-user"
	second.Session = "another-session"
	f.config.Routes = append(f.config.Routes, second)
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Origin == second.Origin && op.Action == "session_candidates" {
			raw, _ := json.Marshal(p.SessionCandidates{})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		}
		return base(op)
	}
	_ = f.Accept(ctx, event(t, "first-work", "任务"))
	_ = f.SubmitOnce(ctx)
	e := event(t, "second-work", "第二个用户任务")
	e.Event.Message.ChatId = new(second.Origin.Chat)
	e.Event.Sender.SenderId.OpenId = new(second.Origin.Actor)
	if err := f.Accept(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if cl.submissions != 1 || cl.task.Request.Origin != second.Origin {
		t.Fatal("waiting choice blocked another origin")
	}
}
func TestSessionPickerLostSendKeepsOriginalPayloadAcrossTextChoice(t *testing.T) {
	f, _, _ := pickerFixture(t)
	ctx := t.Context()
	_ = f.Accept(ctx, event(t, "work", "任务"))
	_ = f.SubmitOnce(ctx)
	pid, _ := currentPrompt(t, f)
	var payloads []string
	f.selectionSender = func(_ context.Context, anchor, message, uuid string, thread bool, raw string) (string, error) {
		payloads = append(payloads, raw)
		if len(payloads) == 1 {
			return "", p.ErrUnavailable
		}
		return "picker-message", nil
	}
	if e := f.SessionUIOnce(ctx); e == nil {
		t.Fatal("send failure not surfaced")
	}
	if e := f.queueSessionChoice(ctx, pid, "new", "text-choice"); e != nil {
		t.Fatal(e)
	}
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if e := f.SessionUIOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if len(payloads) != 2 || payloads[0] != payloads[1] {
		t.Fatal("changed uncertain send payload")
	}
	if e := f.SessionUIOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if len(payloads) != 3 || !strings.Contains(payloads[2], "已选择新会话") {
		t.Fatal("did not patch confirmed card after result")
	}
}

func TestStopCancelsRequestsHeldForSessionSelection(t *testing.T) {
	f, cl, _ := pickerFixture(t)
	ctx := t.Context()
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "ps" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`[]`)}, nil
		}
		return base(op)
	}
	_ = f.Accept(ctx, event(t, "held-engineering", "任务"))
	_ = f.SubmitOnce(ctx)
	_ = f.Accept(ctx, event(t, "stop-held", "/stop"))
	if e := f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	pid, _ := currentPrompt(t, f)
	if e := f.queueSessionChoice(ctx, pid, "new", "choose-new"); e != nil {
		t.Fatal(e)
	}
	if e := f.SessionChoiceOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if e := f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if cl.submissions != 0 {
		t.Fatal("stopped request ran after selection")
	}
}
