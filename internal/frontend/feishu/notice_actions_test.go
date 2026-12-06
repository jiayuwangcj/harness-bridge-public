package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

func noticeFixture(t *testing.T) (Config, *Frontend, *fakeClient, Inbound) {
	t.Helper()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.CardActions = true
	cl := &fakeClient{}
	f := openTest(t, c, cl, func(context.Context, string, string, bool, string) error { return nil })
	f.selectionSender = func(context.Context, string, string, string, bool, string) (string, error) {
		return "owned-notice", nil
	}
	in, err := f.Normalize(event(t, "original-message", "work"))
	if err != nil {
		t.Fatal(err)
	}
	cl.task = p.Task{ID: "original-task", Attempt: "original-attempt", Request: in.Request, State: p.Running}
	return c, f, cl, in
}
func noticeClick(t *testing.T, c Config, in Inbound, id, choice, eventID string) *callback.CardActionTriggerEvent {
	t.Helper()
	o := in.Request.Origin
	raw, _ := json.Marshal(map[string]any{"header": map[string]string{"app_id": c.AppID, "event_id": eventID, "tenant_key": o.Tenant}, "event": map[string]any{"operator": map[string]string{"tenant_key": o.Tenant, "open_id": o.Actor}, "context": map[string]string{"open_chat_id": o.Chat, "open_message_id": "owned-notice"}, "action": map[string]any{"value": map[string]string{"hb_action": "notice_control", "notice": id, "choice": choice}}}})
	var event callback.CardActionTriggerEvent
	if json.Unmarshal(raw, &event) != nil {
		t.Fatal("bad synthetic callback")
	}
	return &event
}
func queueStopNotice(t *testing.T, f *Frontend, cl *fakeClient, in Inbound) {
	t.Helper()
	if err := f.finishChoices(t.Context(), "notice", in, "正在处理。", noticeAction{Label: "停止", Command: "/stop " + cl.task.ID, Task: cl.task.ID, Attempt: cl.task.Attempt}); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
}
func TestNoticeButtonsLostSendRestartAndMutationDedup(t *testing.T) {
	c, f, cl, in := noticeFixture(t)
	defer f.Close()
	var bodies, ids []string
	f.selectionSender = func(_ context.Context, _, _, uuid string, _ bool, card string) (string, error) {
		bodies = append(bodies, card)
		ids = append(ids, uuid)
		return "", p.ErrUnavailable
	}
	if err := f.finishChoices(t.Context(), "notice", in, "正在处理。", noticeAction{Label: "停止", Command: "/stop " + cl.task.ID, Task: cl.task.ID, Attempt: cl.task.Attempt}); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err == nil {
		t.Fatal("unknown send falsely confirmed")
	}
	if len(bodies) != 1 || strings.Contains(bodies[0], "/stop") || !strings.Contains(bodies[0], "blue-50") {
		t.Fatal("buttons expose commands or lose system styling")
	}
	f.Close()
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.selectionSender = func(_ context.Context, _, _, uuid string, _ bool, card string) (string, error) {
		bodies = append(bodies, card)
		ids = append(ids, uuid)
		return "owned-notice", nil
	}
	if err = f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if bodies[0] != bodies[1] || ids[0] != ids[1] {
		t.Fatal("recovery changed uncertain payload/UUID")
	}
	for _, eventID := range []string{"first", "first", "different-platform-event"} {
		if _, err = f.AcceptCard(t.Context(), noticeClick(t, c, in, "notice", "0", eventID)); err != nil {
			t.Fatal(err)
		}
	}
	if err = f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.controls != 1 || cl.submissions != 0 {
		t.Fatal("button repeated control or engineering work", cl.controls)
	}
}
func TestNoticeCallbackScopeAndExpiry(t *testing.T) {
	for _, change := range []string{"app", "tenant", "operator_tenant", "actor", "chat", "message", "index", "expired", "workspace"} {
		t.Run(change, func(t *testing.T) {
			c, f, cl, in := noticeFixture(t)
			defer f.Close()
			queueStopNotice(t, f, cl, in)
			e := noticeClick(t, c, in, "notice", "0", "click")
			switch change {
			case "app":
				e.EventV2Base.Header.AppID = "other-app"
			case "tenant":
				e.EventV2Base.Header.TenantKey = "other-tenant"
			case "operator_tenant":
				x := "other-tenant"
				e.Event.Operator.TenantKey = &x
			case "actor":
				e.Event.Operator.OpenID = "other-actor"
			case "chat":
				e.Event.Context.OpenChatID = "other-chat"
			case "message":
				e.Event.Context.OpenMessageID = "other-message"
			case "index":
				e.Event.Action.Value["choice"] = "99"
			case "expired":
				_, err := f.db.Exec("UPDATE hb_feishu_notices SET expires=0")
				if err != nil {
					t.Fatal(err)
				}
			case "workspace":
				f.config.Routes[0].Binding = &p.WorkspaceBinding{Workspace: in.Request.Workspace, Path: in.Request.WorkspacePath + "/different"}
			}
			if _, err := f.AcceptCard(t.Context(), e); err != nil {
				t.Fatal(err)
			}
			if err := f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if cl.controls != 0 {
				t.Fatal("foreign or stale callback executed")
			}
		})
	}
}
func TestNoticeRechecksScopeAndAttemptAfterClick(t *testing.T) {
	for _, change := range []string{"workspace", "attempt"} {
		t.Run(change, func(t *testing.T) {
			c, f, cl, in := noticeFixture(t)
			defer f.Close()
			queueStopNotice(t, f, cl, in)
			_, err := f.AcceptCard(t.Context(), noticeClick(t, c, in, "notice", "0", "accepted"))
			if err != nil {
				t.Fatal(err)
			}
			if change == "workspace" {
				f.config.Routes[0].Binding = &p.WorkspaceBinding{Workspace: in.Request.Workspace, Path: in.Request.WorkspacePath + "/different"}
			} else {
				cl.task.Attempt = "new-attempt"
			}
			if err = f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if cl.controls != 0 {
				t.Fatal("accepted click retargeted another attempt or directory")
			}
		})
	}
}
func TestNoticeDraftSurvivesNewManagementCaller(t *testing.T) {
	c, f, cl, in := noticeFixture(t)
	defer f.Close()
	result := &dialogueReceipt{Parent: "management-parent"}
	if err := f.finishChoices(context.WithValue(t.Context(), dialogueReceiptKey{}, result), "tool-step", in, "选择操作。", noticeAction{Label: "查看状态", Command: "/status"}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var card string
	f.selectionSender = func(_ context.Context, _, _, _ string, _ bool, raw string) (string, error) {
		card = raw
		return "owned-notice", nil
	}
	if err = f.finish(t.Context(), "management-parent", in, result.Text); err != nil {
		t.Fatal(err)
	}
	if err = f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(card, "查看状态") || !strings.Contains(card, "notice_control") {
		t.Fatal("new caller lost action metadata")
	}
}
func TestNoticeDoesNotReplaceOldUncertainPlainReceipt(t *testing.T) {
	_, f, cl, in := noticeFixture(t)
	defer f.Close()
	raw := renderMessageCard("原提示。", 13)
	key := p.Key("receipt:notice", "0")[:32]
	if _, err := f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,13)", key, p.Key(in.Message, "true", raw), time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	var actual string
	f.reply = func(_ context.Context, _, _ string, _ bool, text string) error { actual = text; return nil }
	if err := f.finishChoices(t.Context(), "notice", in, "原提示。", noticeAction{Label: "停止", Command: "/stop " + cl.task.ID}); err != nil {
		t.Fatal(err)
	}
	var count int
	f.db.QueryRow("SELECT count(*) FROM hb_feishu_notices").Scan(&count)
	if count != 0 {
		t.Fatal("replaced uncertain original card with buttons")
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if actual != raw {
		t.Fatal("old receipt bytes changed")
	}
}
func TestNoticeExpiredUnknownSendNeverUsesANewUUID(t *testing.T) {
	_, f, cl, in := noticeFixture(t)
	defer f.Close()
	if err := f.finishChoices(t.Context(), "notice", in, "提示。", noticeAction{Label: "停止", Command: "/stop " + cl.task.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec("UPDATE hb_feishu_notices SET first_attempt=?", time.Now().Add(-time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	calls := 0
	f.selectionSender = func(context.Context, string, string, string, bool, string) (string, error) {
		calls++
		return "owned-notice", nil
	}
	if err := f.ReceiptOnce(t.Context()); err == nil || calls != 0 {
		t.Fatal("unproven expired send was replayed")
	}
}

func TestKnownContextErrorOffersButtonsWithoutChangingEvidence(t *testing.T) {
	c, f, cl, in := noticeFixture(t)
	defer f.Close()
	cl.task.State = p.Failed
	cl.task.Result = &p.Result{OutputSource: "system", ErrorCode: "claude_context_limit", NativeSession: "old-native", Output: json.RawMessage(`{"text":"上下文已满，用 /compact 再试。"}`)}
	before := p.Fingerprint(cl.task)
	d := p.Delivery{ID: "failed-delivery", TaskID: cl.task.ID, Origin: in.Request.Origin, State: p.Failed, Result: cl.task.Result}
	var bodies, ids []string
	f.selectionSender = func(_ context.Context, _, _, uuid string, _ bool, raw string) (string, error) {
		bodies = append(bodies, raw)
		ids = append(ids, uuid)
		return "", p.ErrUnavailable
	}
	if err := f.Deliver(t.Context(), d); err == nil {
		t.Fatal("unknown error-card send was falsely confirmed")
	}
	f.Close()
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.selectionSender = func(_ context.Context, _, _, uuid string, _ bool, raw string) (string, error) {
		bodies = append(bodies, raw)
		ids = append(ids, uuid)
		return "owned-notice", nil
	}
	if err = f.Deliver(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || bodies[0] != bodies[1] || ids[0] != ids[1] || !strings.Contains(bodies[1], "压缩上下文") || strings.Contains(bodies[1], "/compact") || !strings.Contains(bodies[1], "red-50") {
		t.Fatal("failed result did not freeze concise button card")
	}
	if p.Fingerprint(cl.task) != before || cl.controls != 0 || cl.submissions != 0 {
		t.Fatal("delivery rewrote execution evidence or reran work")
	}
}
func TestNewResultButtonsNeverReplaceModelContentOrOldAttempt(t *testing.T) {
	for _, mode := range []string{"model", "old_system_attempt"} {
		t.Run(mode, func(t *testing.T) {
			_, f, cl, in := noticeFixture(t)
			defer f.Close()
			cl.task.State = p.Failed
			source := "system"
			if mode == "model" {
				source = "model"
			}
			text := "故障解释：请保留 `example /compact` 原文。"
			raw, _ := json.Marshal(map[string]string{"text": text})
			cl.task.Result = &p.Result{OutputSource: source, ErrorCode: "claude_context_limit", Output: raw}
			d := p.Delivery{ID: "result-delivery", TaskID: cl.task.ID, Origin: in.Request.Origin, State: p.Failed, Result: cl.task.Result}
			if mode == "old_system_attempt" {
				card := renderMessageCard(text, 15)
				if _, err := f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,15)", p.Key("result:"+d.ID, "0")[:32], p.Key(in.Message, "true", card), time.Now().UnixMilli()); err != nil {
					t.Fatal(err)
				}
			}
			var body string
			f.reply = func(_ context.Context, _, _ string, _ bool, raw string) error { body = raw; return nil }
			if err := f.Deliver(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(body, "example /compact") {
				t.Fatal("model or attempted system content changed")
			}
			var count int
			f.db.QueryRow("SELECT count(*) FROM hb_feishu_notices").Scan(&count)
			if count != 0 {
				t.Fatal("unexpected replacement button card")
			}
		})
	}
}

func TestAntigravityModelErrorOffersModelSelection(t *testing.T) {
	_, f, cl, in := noticeFixture(t)
	defer f.Close()
	cl.task.State = p.Failed
	cl.task.Result = &p.Result{OutputSource: "system", ErrorCode: "antigravity_model_effort_conflict"}
	d := p.Delivery{ID: "antigravity-failed-delivery", TaskID: cl.task.ID, Origin: in.Request.Origin, State: p.Failed, Result: cl.task.Result}
	var body string
	f.selectionSender = func(_ context.Context, _, _, _ string, _ bool, raw string) (string, error) {
		body = raw
		return "owned-notice", nil
	}
	if err := f.Deliver(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "思考强度冲突") || !strings.Contains(body, "选择模型") || cl.submissions != 0 {
		t.Fatalf("missing recovery guidance: %s", body)
	}
}

func TestNativeGuardRejectsCompactingAReplacementSession(t *testing.T) {
	c, f, _, in := noticeFixture(t)
	defer f.Close()
	cl := &managedClient{}
	f.client = cl
	compacts := 0
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "compact_info" {
			compacts++
		}
		raw, _ := json.Marshal(map[string]string{"native_session": "replacement-native"})
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	if err := f.finishChoices(t.Context(), "notice", in, "上下文已满。", noticeAction{Label: "压缩上下文", Command: "/compact", Native: "original-native"}); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := f.AcceptCard(t.Context(), noticeClick(t, c, in, "notice", "0", "click"))
	if err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if compacts != 0 || cl.submissions != 0 {
		t.Fatal("old context-error button compacted another native session")
	}
}
func TestNoticeCannotBeUsedFromAnotherFrontend(t *testing.T) {
	c, f, cl, in := noticeFixture(t)
	queueStopNotice(t, f, cl, in)
	f.Close()
	c.ID = "different-frontend"
	c.Routes[0].Origin.Frontend = c.ID
	other, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	_, err = other.AcceptCard(t.Context(), noticeClick(t, c, in, "notice", "0", "cross-frontend"))
	if err != nil {
		t.Fatal(err)
	}
	if err = other.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.controls != 0 {
		t.Fatal("action crossed frontend instance")
	}
}
func TestWorkingControlsStayShortAndOrdinaryStatusOnlyHasStop(t *testing.T) {
	_, f, cl, _ := noticeFixture(t)
	defer f.Close()
	raw := renderTaskStatus(cl.task, true)
	if !strings.Contains(raw, "停止") || strings.Contains(raw, "调整") || strings.Contains(raw, "/stop") || strings.Contains(raw, "需要补充") {
		t.Fatal("working card contains tutorial or unrelated controls")
	}
	paused := cl.task
	paused.Result = &p.Result{Phase: "paused", ErrorCode: "usageLimitExceeded"}
	raw = renderTaskStatus(paused, true)
	if !strings.Contains(raw, "尝试继续") || !strings.Contains(raw, "取消任务") || !strings.Contains(raw, "自动继续") || strings.Contains(raw, "/resume") {
		t.Fatal("paused card hides actionable controls")
	}
}

func TestNaturalManagementMenuUsesPersistentButtons(t *testing.T) {
	_, f, cl, _ := noticeFixture(t)
	defer f.Close()
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "help"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "management-menu", "显示管理选项")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var body string
	f.selectionSender = func(_ context.Context, _, _, _ string, _ bool, raw string) (string, error) {
		body = raw
		return "owned-notice", nil
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"选择 Agent", "工作目录", "历史会话", "余额与限额", "故障恢复"} {
		if !strings.Contains(body, label) {
			t.Fatal("management response lost menu button", label)
		}
	}
	if strings.Contains(body, "/target") || strings.Contains(body, "/workspace") || plans != 1 || cl.submissions != 0 {
		t.Fatal("management menu became command tutorial or dispatched work")
	}
}
func TestHandoffButtonCannotCancelALaterSwitch(t *testing.T) {
	c, f, cl, in := noticeFixture(t)
	defer f.Close()
	for _, id := range []string{"first-handoff", "later-handoff"} {
		if _, err := f.db.Exec("INSERT INTO hb_feishu_handoffs(id,origin,state,data) VALUES(?,?,'applied','{}')", id, p.Fingerprint(in.Request.Origin)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.finishChoices(t.Context(), "notice", in, "正在交接。", noticeAction{Label: "取消切换", Command: "/handoff cancel", Handoff: "first-handoff"}); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := f.AcceptCard(t.Context(), noticeClick(t, c, in, "notice", "0", "old-card"))
	if err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var state string
	f.db.QueryRow("SELECT state FROM hb_feishu_handoffs WHERE id='later-handoff'").Scan(&state)
	if state != "applied" || cl.controls != 0 {
		t.Fatal("old handoff button affected later switch")
	}
}

func TestNoticeGuardReadFailureDoesNotBlockLaterControls(t *testing.T) {
	c, f, _, in := noticeFixture(t)
	defer f.Close()
	cl := &managedClient{}
	f.client = cl
	cl.manage = func(p.AgentOperation) (p.AgentResponse, error) { return p.AgentResponse{}, p.ErrUnavailable }
	if err := f.finishChoices(t.Context(), "notice", in, "上下文已满。", noticeAction{Label: "压缩上下文", Command: "/compact", Native: "old-native"}); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := f.AcceptCard(t.Context(), noticeClick(t, c, in, "notice", "0", "guard-offline"))
	if err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var pending int
	if err = f.db.QueryRow("SELECT count(*) FROM hb_feishu_ingress WHERE done=0").Scan(&pending); err != nil || pending != 0 {
		t.Fatal("read-only preflight failure blocked later controls", err, pending)
	}
	if err = f.Accept(t.Context(), event(t, "fresh-help", "/help")); err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts WHERE message='fresh-help'").Scan(&pending); err != nil || pending != 1 {
		t.Fatal("new caller could not get a response", err)
	}
	if cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("failed guard repeated engineering work")
	}
}
