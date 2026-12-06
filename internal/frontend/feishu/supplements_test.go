package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

type supplementClient struct {
	managedClient
	seen         map[string]p.Control
	calls        int
	lost         bool
	getError     bool
	badReceipt   bool
	controlError error
	getHook      func()
	history      map[string]p.Task
}

func (c *supplementClient) Submit(ctx context.Context, r p.Request) (p.Task, error) {
	if c.history == nil {
		c.history = map[string]p.Task{}
	}
	c.history[c.task.ID] = c.task
	return c.fakeClient.Submit(ctx, r)
}
func (c *supplementClient) Get(_ context.Context, id string) (p.Task, error) {
	if c.getHook != nil {
		c.getHook()
	}
	if c.getError {
		return p.Task{}, p.ErrUnavailable
	}
	if c.task.ID != id {
		if t, ok := c.history[id]; ok {
			return t, nil
		}
	}
	return c.task, nil
}
func (c *supplementClient) Control(_ context.Context, id string, control p.Control) (p.ControlReceipt, error) {
	c.calls++
	if c.controlError != nil {
		return p.ControlReceipt{}, c.controlError
	}
	if c.seen == nil {
		c.seen = map[string]p.Control{}
	}
	if old, ok := c.seen[control.ID]; ok && p.Fingerprint(old) != p.Fingerprint(control) {
		return p.ControlReceipt{}, p.ErrConflict
	}
	c.seen[control.ID] = control
	if c.lost {
		c.lost = false
		return p.ControlReceipt{}, p.ErrUnavailable
	}
	if c.badReceipt {
		control.Payload = json.RawMessage(`{"text":"different text"}`)
	}
	return p.ControlReceipt{TaskID: id, Attempt: "active-attempt", Control: control, Status: "submitted"}, nil
}
func supplementFixture(t *testing.T) (*Frontend, *supplementClient) {
	t.Helper()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.CardActions = true
	cl := &supplementClient{}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	in, err := f.Normalize(event(t, "original", "original task"))
	if err != nil {
		t.Fatal(err)
	}
	cl.task = p.Task{ID: "active-task", Attempt: "active-attempt", State: p.Running, Request: in.Request}
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		var v any
		switch op.Action {
		case "ps":
			v = []p.Task{cl.task}
		case "session_busy":
			v = map[string]bool{"busy": !cl.task.State.Terminal()}
		case "workspaces":
			v = map[string]string{"workspace": in.Request.Workspace, "path": in.Request.WorkspacePath}
		default:
			return p.AgentResponse{}, p.ErrUnsupported
		}
		raw, _ := json.Marshal(v)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	f.selectionSender = func(_ context.Context, anchor, message, uuid string, thread bool, raw string) (string, error) {
		if message != "" {
			return message, nil
		}
		return "supplement-message-" + uuid, nil
	}
	return f, cl
}
func supplementDraft(t *testing.T, f *Frontend) (string, supplement, string, string) {
	t.Helper()
	var id, raw, state, message string
	if err := f.db.QueryRow("SELECT id,data,state,message FROM hb_feishu_supplements ORDER BY rowid DESC LIMIT 1").Scan(&id, &raw, &state, &message); err != nil {
		t.Fatal(err)
	}
	var v supplement
	if json.Unmarshal([]byte(raw), &v) != nil {
		t.Fatal("invalid draft")
	}
	return id, v, state, message
}
func supplementClick(t *testing.T, f *Frontend, pid, choice string) *callback.CardActionTriggerEvent {
	t.Helper()
	var message string
	if err := f.db.QueryRow("SELECT message FROM hb_feishu_supplements WHERE id=?", pid).Scan(&message); err != nil {
		t.Fatal(err)
	}
	o := f.config.Routes[0].Origin
	raw, _ := json.Marshal(map[string]any{"header": map[string]string{"app_id": o.App, "tenant_key": o.Tenant, "event_id": "synthetic-click"}, "event": map[string]any{"operator": map[string]string{"open_id": o.Actor, "tenant_key": o.Tenant}, "context": map[string]string{"open_chat_id": o.Chat, "open_message_id": message}, "action": map[string]any{"value": map[string]string{"hb_action": "supplement_choice", "prompt": pid, "choice": choice}}}})
	var v callback.CardActionTriggerEvent
	if json.Unmarshal(raw, &v) != nil {
		t.Fatal("invalid click")
	}
	return &v
}
func offer(t *testing.T, f *Frontend, message, text string) string {
	t.Helper()
	if err := f.Accept(t.Context(), event(t, message, text)); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	id, _, _, _ := supplementDraft(t, f)
	if err := f.SupplementUIOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	return id
}
func TestStatusCardsOnlyOfferStopWithoutSupplement(t *testing.T) {
	for _, state := range []p.State{p.Queued, p.Running, p.Succeeded} {
		t.Run(string(state), func(t *testing.T) {
			content := renderTaskStatus(p.Task{ID: "task", Attempt: "attempt", State: state, Request: p.Request{RequestID: "anchor"}}, true)
			if strings.Contains(content, `"steer"`) || strings.Contains(content, "调整方向") {
				t.Fatal("unbound adjustment button still shown")
			}
			if got := strings.Count(content, `"hb_action":"stop"`); state.Terminal() && got != 0 || !state.Terminal() && got != 1 {
				t.Fatal("wrong status controls", content)
			}
		})
	}
}
func TestSupplementDefaultsToQueueAndAdjustPreservesExactOriginalText(t *testing.T) {
	f, cl := supplementFixture(t)
	text := "请补充检查日志\n保留  两个空格和🙂\n`/stop` 只是示例"
	pid := offer(t, f, "supplement", text)
	_, draft, state, _ := supplementDraft(t, f)
	if state != "queued" || draft.Text != text || cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("default queue submitted before activity ended")
	}
	card := renderSupplement(pid, draft, "queued", true)
	if !strings.Contains(card, `"content":"调整"`) || !strings.Contains(card, `"content":"取消"`) || strings.Count(card, `"tag":"button"`) != 2 || strings.Contains(card, "确认后") {
		t.Fatal("missing explicit choices")
	}
	click := supplementClick(t, f, pid, "append")
	if _, err := f.AcceptCard(t.Context(), click); err != nil {
		t.Fatal(err)
	}
	_, _ = f.AcceptCard(t.Context(), click)
	if cl.calls != 0 {
		t.Fatal("callback performed remote control")
	}
	for range 2 {
		if err := f.SupplementOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cl.calls != 1 || len(cl.seen) != 1 || cl.submissions != 0 {
		t.Fatal("duplicate confirmation or new task created")
	}
	for _, control := range cl.seen {
		var payload struct {
			Text string `json:"text"`
		}
		_ = json.Unmarshal(control.Payload, &payload)
		if payload.Text != text {
			t.Fatal("appended a different message")
		}
	}
}
func TestSupplementDefaultQueuePreservesOriginalAdmission(t *testing.T) {
	f, cl := supplementFixture(t)
	text := "这是独立的下一项工作"
	_ = offer(t, f, "next-work", text)
	if err := f.SupplementOnce(t.Context()); err != nil || cl.submissions != 0 || cl.calls != 0 {
		t.Fatal("default queue ran early", err)
	}
	cl.task.State = p.Succeeded
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.SubmitOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cl.submissions != 1 || cl.calls != 0 || cl.task.Request.RequestID != "next-work" {
		t.Fatal("queue choice steered or duplicated original request")
	}
	var payload struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(cl.task.Request.Input, &payload)
	if payload.Text != text {
		t.Fatal("queued rewritten content")
	}
	var receipt string
	if err := f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE id=?", p.Key(f.config.AppID, f.config.Routes[0].Origin.Tenant, "next-work")).Scan(&receipt); err != nil || !strings.Contains(receipt, "已排队") {
		t.Fatal("confirmation acknowledgement hid actual admission receipt", err)
	}
}
func TestSupplementRejectsStaleTaskWorkspaceExpiryAndForeignClicks(t *testing.T) {
	for _, mode := range []string{"task-ended", "attempt-changed", "task-changed", "workspace-changed", "foreign-actor", "foreign-tenant", "foreign-app", "foreign-chat", "foreign-message"} {
		t.Run(mode, func(t *testing.T) {
			f, cl := supplementFixture(t)
			pid := offer(t, f, "new-content", "specific content")
			click := supplementClick(t, f, pid, "append")
			switch mode {
			case "expired":
				_, _ = f.db.Exec("UPDATE hb_feishu_supplements SET expires=?", time.Now().Add(-time.Minute).Unix())
			case "foreign-actor":
				click.Event.Operator.OpenID = "foreign"
			case "foreign-tenant":
				click.Event.Operator.TenantKey = new("foreign")
			case "foreign-app":
				click.EventV2Base.Header.AppID = "foreign"
			case "foreign-chat":
				click.Event.Context.OpenChatID = "foreign"
			case "foreign-message":
				click.Event.Context.OpenMessageID = "foreign"
			}
			_, _ = f.AcceptCard(t.Context(), click)
			switch mode {
			case "task-ended":
				cl.task.State = p.Succeeded
			case "attempt-changed":
				cl.task.Attempt = "other-attempt"
			case "task-changed":
				cl.task.ID = "other-task"
			case "workspace-changed":
				f.config.Routes[0].Binding.Path = filepath.Join(t.TempDir(), "elsewhere")
			}
			if err := f.SupplementOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if cl.calls != 0 || cl.submissions != 0 {
				t.Fatal("stale or foreign confirmation changed task")
			}
		})
	}
}
func TestMultipleQueuedSupplementsStayIndependent(t *testing.T) {
	f, cl := supplementFixture(t)
	old := offer(t, f, "old-text", "old content")
	fresh := offer(t, f, "fresh-text", "corrected content")
	_, _ = f.AcceptCard(t.Context(), supplementClick(t, f, old, "cancel"))
	_ = f.SupplementOnce(t.Context())
	if cl.calls != 0 {
		t.Fatal("obsolete content appended")
	}
	_, _ = f.AcceptCard(t.Context(), supplementClick(t, f, fresh, "append"))
	_ = f.SupplementOnce(t.Context())
	for _, control := range cl.seen {
		if !strings.Contains(string(control.Payload), "corrected content") {
			t.Fatal("used most recent chat instead of frozen draft")
		}
	}
	if cl.calls != 1 {
		t.Fatal("new content not appended")
	}
}
func TestNaturalSteerStagesUserTextInsteadOfPlannerRewrite(t *testing.T) {
	f, cl := supplementFixture(t)
	text := "方向改一下，先核对设备状态，别重启。"
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "steer", Argument: "planner rewrote this"}}}, nil
	})
	_ = f.Accept(t.Context(), managementEvent(t, "natural-steer", text))
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, draft, state, _ := supplementDraft(t, f)
	if state != "chosen" || draft.Text != text || cl.calls != 0 {
		t.Fatal("planner changed explicit direction before dispatch")
	}
}
func TestFreshAgentRecoversLostSupplementResponseWithoutDuplicateControl(t *testing.T) {
	f, cl := supplementFixture(t)
	pid := offer(t, f, "content", "confirmed text")
	_, _ = f.AcceptCard(t.Context(), supplementClick(t, f, pid, "append"))
	cl.lost = true
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, state, _ := supplementDraft(t, f)
	if state != "unknown" {
		t.Fatal("lost response reported success")
	}
	config := f.config
	sender := f.selectionSender
	_ = f.Close()
	fresh, err := Open(t.Context(), config, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	fresh.selectionSender = sender
	if err := fresh.SupplementOnce(t.Context()); err != nil || cl.calls != 1 {
		t.Fatal("restart replayed uncertain control")
	}
	cl.task.State = p.Succeeded // Existing receipt remains queryable after completion.
	in, _ := fresh.Normalize(event(t, "recover-confirmed", "/append recover "+pid))
	if err := fresh.supplementCommand(t.Context(), "recovery", in, []string{"recover", pid}); err != nil {
		t.Fatal(err)
	}
	if err := fresh.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, state, _ = supplementDraft(t, fresh)
	if state != "done" || len(cl.seen) != 1 || cl.calls != 2 || cl.submissions != 0 {
		t.Fatal("fresh agent duplicated or changed original control")
	}
}
func TestSupplementCardDeliveryRetriesStableUUIDAndFrozenContent(t *testing.T) {
	f, cl := supplementFixture(t)
	var uuids, contents []string
	failed := true
	f.selectionSender = func(_ context.Context, _, message, uuid string, _ bool, content string) (string, error) {
		uuids = append(uuids, uuid)
		contents = append(contents, content)
		if failed {
			return "", p.ErrUnavailable
		}
		if message != "" {
			return message, nil
		}
		return "delivered-card", nil
	}
	_ = f.Accept(t.Context(), event(t, "supplement", "original supplement"))
	_ = f.SubmitOnce(t.Context())
	if err := f.SupplementUIOnce(t.Context()); err == nil {
		t.Fatal("expected delivery failure")
	}
	failed = false
	_ = f.SupplementUIOnce(t.Context())
	if len(uuids) != 2 || uuids[0] != uuids[1] || contents[0] != contents[1] || cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("delivery retry changed action or performed execution")
	}
}
func TestNaturalCorrectionWithdrawsUnconfirmedSupplement(t *testing.T) {
	f, cl := supplementFixture(t)
	pid := offer(t, f, "old-supplement", "这条不要执行")
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{ReplacePending: true, Calls: []port.DialogueCall{{Name: "ps"}}}, nil
	})
	_ = f.Accept(t.Context(), managementEvent(t, "withdraw", "取消刚刚未确认的补充"))
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, state, _ := supplementDraft(t, f)
	if state != "cancelled" {
		t.Fatal("natural correction left old content selectable")
	}
	_, _ = f.AcceptCard(t.Context(), supplementClick(t, f, pid, "append"))
	_ = f.SupplementOnce(t.Context())
	if cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("withdrawn supplement executed")
	}
}
func TestStopCompletionRemovesSupplementAdjustmentButtons(t *testing.T) {
	f, cl := supplementFixture(t)
	_ = offer(t, f, "content", "补充检查")
	if err := f.trackTask(t.Context(), cl.task); err != nil {
		t.Fatal(err)
	}
	cl.task.State = p.Cancelled
	f.status = func(context.Context, p.Task, string, string, int64) (string, error) { return "status-view", nil }
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, v, state, _ := supplementDraft(t, f)
	if state != "queued" {
		t.Fatal("stopping original task discarded pending input")
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, v, state, _ = supplementDraft(t, f)
	if state != "done" || strings.Contains(renderSupplement("id", v, state, true), `"hb_action"`) {
		t.Fatal("released queue retained adjustment buttons")
	}

}
func TestUndeliveredSupplementCannotBeConfirmedAndRemainsCancellable(t *testing.T) {
	f, cl := supplementFixture(t)
	_ = f.Accept(t.Context(), event(t, "content", "待展示原文"))
	_ = f.SubmitOnce(t.Context())
	pid, v, _, _ := supplementDraft(t, f)
	if err := f.chooseSupplement(t.Context(), pid, "append", v.In.Request); err == nil {
		t.Fatal("unseen card confirmed")
	}
	if err := f.chooseSupplement(t.Context(), pid, "cancel", v.In.Request); err != nil {
		t.Fatal(err)
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.calls != 0 {
		t.Fatal("undelivered original content executed")
	}
}
func TestSupplementLookupFailureAndControlJournalFailureDoNotReplay(t *testing.T) {
	f, cl := supplementFixture(t)
	pid := offer(t, f, "content", "确认过的补充")
	_, _ = f.AcceptCard(t.Context(), supplementClick(t, f, pid, "append"))
	cl.getError = true
	if err := f.SupplementOnce(t.Context()); err == nil || cl.calls != 0 {
		t.Fatal("lookup failure submitted control")
	}
	cl.getError = false
	// Fail after the remote accepted the control but before recording its result.
	_, err := f.db.Exec("CREATE TRIGGER supplement_result_failure BEFORE UPDATE ON hb_feishu_supplements WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SupplementOnce(t.Context()); err == nil {
		t.Fatal("failed result write reported success")
	}
	_, err = f.db.Exec("DROP TRIGGER supplement_result_failure")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, state, _ := supplementDraft(t, f)
	if state != "unknown" || cl.calls != 1 {
		t.Fatal("in-flight control automatically repeated")
	}
}
func TestQueuedSupplementSurvivesConfirmationLookupFailure(t *testing.T) {
	f, cl := supplementFixture(t)
	_ = offer(t, f, "queued-content", "作为新任务保留")
	cl.task.State = p.Succeeded
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := f.db.Exec("ALTER TABLE hb_feishu_supplements RENAME TO temporarily_unavailable")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err == nil {
		t.Fatal("database failure treated as invalid confirmation")
	}
	_, err = f.db.Exec("ALTER TABLE temporarily_unavailable RENAME TO hb_feishu_supplements")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.submissions != 1 || cl.calls != 0 {
		t.Fatal("confirmed queue request discarded or steered")
	}
}
func TestSupplementDoesNotConfirmAReceiptForDifferentContent(t *testing.T) {
	f, cl := supplementFixture(t)
	pid := offer(t, f, "content", "唯一已确认的原文")
	cl.badReceipt = true
	_, _ = f.AcceptCard(t.Context(), supplementClick(t, f, pid, "append"))
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, state, _ := supplementDraft(t, f)
	if state != "unknown" || cl.calls != 1 {
		t.Fatal("different control payload reported as this supplement")
	}
}
func TestIndependentFrontendsCannotReuseEachOthersSupplementCard(t *testing.T) {
	f1, c1 := supplementFixture(t)
	f2, c2 := supplementFixture(t)
	f2.config.ID = "another-frontend"
	f2.config.Routes[0].Origin.Frontend = f2.config.ID
	c2.task.Request.Origin.Frontend = f2.config.ID
	pid1 := offer(t, f1, "same-message", "first instance content")
	pid2 := offer(t, f2, "same-message", "second instance content")
	if pid1 == pid2 {
		t.Fatal("confirmation identity omitted frontend scope")
	}
	_, _ = f2.AcceptCard(t.Context(), supplementClick(t, f1, pid1, "append"))
	if err := f2.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if c1.calls != 0 || c2.calls != 0 {
		t.Fatal("foreign instance confirmation executed")
	}
	_, _ = f2.AcceptCard(t.Context(), supplementClick(t, f2, pid2, "append"))
	if err := f2.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if c1.calls != 0 || c2.calls != 1 {
		t.Fatal("own confirmation failed or affected other instance")
	}
}

func TestDefaultQueuedMessagesPreserveFIFOAndCancelOnlyOne(t *testing.T) {
	f, cl := supplementFixture(t)
	first := offer(t, f, "first", "first original")
	second := offer(t, f, "second", "second original")
	third := offer(t, f, "third", "third original")
	if err := f.chooseSupplement(t.Context(), second, "cancel", cl.task.Request); err != nil {
		t.Fatal(err)
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.SupplementOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cl.submissions != 0 || cl.calls != 0 {
		t.Fatal("default queue submitted during active turn")
	}
	cl.task.State = p.Succeeded
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.task.Request.RequestID != "first" || cl.submissions != 1 {
		t.Fatal("queue reordered or required confirmation")
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var state string
	f.db.QueryRow("SELECT state FROM hb_feishu_supplements WHERE id=?", third).Scan(&state)
	if state != "queued" {
		t.Fatal("next message released while first remained active")
	}
	cl.task.State = p.Succeeded
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.task.Request.RequestID != "third" || cl.submissions != 2 || cl.calls != 0 {
		t.Fatal("cancelled message submitted or FIFO lost")
	}
	for _, id := range []string{first, third} {
		f.db.QueryRow("SELECT state FROM hb_feishu_supplements WHERE id=?", id).Scan(&state)
		if state != "done" {
			t.Fatal("queue release not durable")
		}
	}
}
func TestCancelDuringDefaultQueueReleaseWinsBeforeAdmission(t *testing.T) {
	f, cl := supplementFixture(t)
	pid := offer(t, f, "cancel-race", "must never reach a model")
	cl.task.State = p.Succeeded
	entered, release := make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	cl.getHook = func() {
		if once.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	finished := make(chan error, 1)
	go func() { finished <- f.SupplementOnce(t.Context()) }()
	<-entered
	if err := f.chooseSupplement(t.Context(), pid, "cancel", cl.task.Request); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	cl.getHook = nil
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, _, state, _ := supplementDraft(t, f)
	if state != "cancelled" || cl.submissions != 0 || cl.calls != 0 {
		t.Fatal("acknowledged cancellation lost to automatic queue release")
	}
}
func TestDefaultQueueSurvivesRestartExpiryAndCardDeliveryFailure(t *testing.T) {
	f, cl := supplementFixture(t)
	f.selectionSender = func(context.Context, string, string, string, bool, string) (string, error) {
		return "", p.ErrUnavailable
	}
	f.Accept(t.Context(), event(t, "durable-queued", "persistent original"))
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.db.Exec("UPDATE hb_feishu_supplements SET expires=?", time.Now().Add(-time.Hour).Unix())
	if err := f.SupplementUIOnce(t.Context()); err == nil {
		t.Fatal("expected card failure")
	}
	config := f.config
	f.Close()
	fresh, err := Open(t.Context(), config, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	cl.task.State = p.Succeeded
	if err := fresh.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := fresh.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.submissions != 1 || cl.calls != 0 || cl.task.Request.RequestID != "durable-queued" {
		t.Fatal("default queue required a card acknowledgement or expired silently")
	}
}
func TestUnsupportedAdjustmentKeepsDefaultQueueAndUnknownNeverFallsBack(t *testing.T) {
	for _, mode := range []string{"unsupported", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			f, cl := supplementFixture(t)
			pid := offer(t, f, "fallback", "original new direction")
			if mode == "unsupported" {
				cl.controlError = p.ErrUnsupported
			} else {
				cl.lost = true
			}
			if err := f.chooseSupplement(t.Context(), pid, "adjust", cl.task.Request); err != nil {
				t.Fatal(err)
			}
			if err := f.SupplementOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			_, _, state, _ := supplementDraft(t, f)
			if mode == "unsupported" && state != "queued" || mode == "unknown" && state != "unknown" {
				t.Fatal("incorrect failed-control state")
			}
			cl.task.State = p.Succeeded
			for range 2 {
				if err := f.SupplementOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := f.SubmitOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			expected := 0
			if mode == "unsupported" {
				expected = 1
			}
			if cl.submissions != expected || cl.calls != 1 {
				t.Fatal("lost text or duplicated an uncertain steer")
			}
		})
	}
}

func TestUpgradeMigratesOrdinaryPendingCardToDefaultQueueWithoutInference(t *testing.T) {
	f, cl := supplementFixture(t)
	offer(t, f, "legacy-pending", "old original text")
	if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET state='waiting'"); err != nil {
		t.Fatal(err)
	}
	config := f.config
	f.Close()
	fresh, err := Open(t.Context(), config, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	_, v, state, _ := supplementDraft(t, fresh)
	if state != "queued" || v.Text != "old original text" || cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("migration changed content or executed an agent")
	}
}

func TestQueuedCardMigrationPreservesUnknownFirstSendThenPatchesTwoButtons(t *testing.T) {
	f, cl := supplementFixture(t)
	offer(t, f, "migration-ack-loss", "frozen user text")
	old := `{"config":{},"elements":[{"tag":"div","text":{"tag":"plain_text","content":"legacy content"}}]}`
	if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET state='waiting',message='',first_attempt=?,initial_card=?", time.Now().Unix(), old); err != nil {
		t.Fatal(err)
	}
	config := f.config
	f.Close()
	fresh, err := Open(t.Context(), config, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	var sends []string
	fresh.selectionSender = func(_ context.Context, _, message, _ string, _ bool, content string) (string, error) {
		sends = append(sends, content)
		return "known-card", nil
	}
	for range 2 {
		if err := fresh.SupplementUIOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(sends) != 2 || sends[0] != old || strings.Count(sends[1], `"tag":"button"`) != 2 || !strings.Contains(sends[1], `"content":"调整"`) {
		t.Fatal("migration changed an uncertain send or failed to refresh buttons")
	}
	if cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("card recovery submitted inference")
	}
}
