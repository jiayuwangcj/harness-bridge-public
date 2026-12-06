package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func ageAttention(t *testing.T, f *Frontend) {
	t.Helper()
	if _, err := f.db.Exec("UPDATE hb_feishu_input_attention SET received=0"); err != nil {
		t.Fatal(err)
	}
}
func waitResponsive(t *testing.T, ch <-chan error) {
	t.Helper()
	select {
	case err := <-ch:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("new input waited behind an unrelated operation")
	}
}
func TestNaturalStopAndAcknowledgementBypassBlockedSameWindowPlanner(t *testing.T) {
	f, cl := supplementFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var plans atomic.Int32
	f.planner = testPlanner(func(_ context.Context, input port.DialogueInput) (port.DialoguePlan, error) {
		plans.Add(1)
		if input.Text == "slow routing" {
			close(entered)
			<-release
			return port.DialoguePlan{Clarification: "older management response"}, nil
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "stop"}}}, nil
	})
	var received atomic.Int32
	f.reply = func(_ context.Context, to, _ string, _ bool, body string) error {
		if to == "slow" && strings.Contains(body, "已收到") {
			received.Add(1)
		}
		return nil
	}
	if err := f.Accept(t.Context(), managementEvent(t, "slow", "slow routing")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.DialogueOnce(t.Context()) }()
	<-entered
	defer func() { close(release); waitResponsive(t, done) }()
	ageAttention(t, f)
	if err := f.AttentionOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil || received.Load() != 1 {
		t.Fatal("no acknowledgement during planning", err)
	}
	if err := f.Accept(t.Context(), managementEvent(t, "stop-now", "停止当前任务")); err != nil {
		t.Fatal(err)
	}
	next := make(chan error, 1)
	go func() { next <- f.DialogueOnce(t.Context()) }()
	waitResponsive(t, next)
	if cl.calls != 1 || cl.submissions != 0 || plans.Load() != 2 {
		t.Fatal("new natural stop blocked or replayed work")
	}
	if err := f.DialogueOnce(t.Context()); err != nil || plans.Load() != 2 {
		t.Fatal("stale scan replanned completed input", err)
	}
}
func TestAllPlannerWorkersBusyStillAcknowledgesNewInput(t *testing.T) {
	f, _ := supplementFixture(t)
	entered, release := make(chan struct{}, 4), make(chan struct{})
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		entered <- struct{}{}
		<-release
		return port.DialoguePlan{Clarification: "completed routing"}, nil
	})
	done := make(chan error, 4)
	for i := range 4 {
		if err := f.Accept(t.Context(), managementEvent(t, fmt.Sprint("slow-", i), "slow")); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		go func() { done <- f.DialogueOnce(t.Context()) }()
	}
	for range 4 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("same-window planners unnecessarily serialized")
		}
	}
	defer func() {
		close(release)
		for range 4 {
			waitResponsive(t, done)
		}
	}()
	var acknowledged atomic.Bool
	f.reply = func(_ context.Context, to, _ string, _ bool, body string) error {
		if to == "new-input" && strings.Contains(body, "已收到") {
			acknowledged.Store(true)
		}
		return nil
	}
	if err := f.Accept(t.Context(), event(t, "new-input", "现在补充一句")); err != nil {
		t.Fatal(err)
	}
	ageAttention(t, f)
	if err := f.AttentionOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil || !acknowledged.Load() {
		t.Fatal("all busy planners silenced new input", err)
	}
}
func queueReceipt(t *testing.T, f *Frontend, message, text string) {
	t.Helper()
	if err := f.Accept(t.Context(), event(t, message, text)); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(event(t, message, text))
	if err != nil {
		t.Fatal(err)
	}
	id := p.Key(in.Request.Origin.App, in.Request.Origin.Tenant, in.Message)
	if err := f.finish(t.Context(), id, in, text); err != nil {
		t.Fatal(err)
	}
}
func TestOldDeliveryFailureNeverBlocksNewMessagesInSameWindow(t *testing.T) {
	f, cl := supplementFixture(t)
	var bodies, ids []string
	newSends := 0
	failed := true
	f.reply = func(_ context.Context, to, id string, _ bool, body string) error {
		if to == "old-message" {
			bodies = append(bodies, body)
			ids = append(ids, id)
			if failed {
				return p.ErrUnavailable
			}
		}
		if to == "new-message" {
			newSends++
		}
		return nil
	}
	queueReceipt(t, f, "old-message", "old response")
	queueReceipt(t, f, "new-message", "new response")
	if err := f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) || newSends != 1 {
		t.Fatal("failed old reply blocked new message", err)
	}
	if err := f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) || newSends != 1 {
		t.Fatal("new reply repeated", err)
	}
	if ids[0] != ids[1] || bodies[0] != bodies[1] {
		t.Fatal("uncertain old reply changed identity")
	}
	failed = false
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("delivery retry executed work")
	}
}
func TestBlockedChannelRequestDoesNotHoldNewReplyWorker(t *testing.T) {
	f, _ := supplementFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var newSent atomic.Bool
	f.reply = func(_ context.Context, to, _ string, _ bool, _ string) error {
		if to == "blocked" {
			once.Do(func() { close(entered) })
			<-release
			return p.ErrUnavailable
		}
		if to == "fresh" {
			newSent.Store(true)
		}
		return nil
	}
	queueReceipt(t, f, "blocked", "old response")
	done := make(chan error, 1)
	go func() { done <- f.ReceiptOnce(t.Context()) }()
	<-entered
	defer func() {
		close(release)
		if err := <-done; !errors.Is(err, p.ErrUnavailable) {
			t.Error(err)
		}
	}()
	queueReceipt(t, f, "fresh", "new response")
	next := make(chan error, 1)
	go func() { next <- f.ReceiptOnce(t.Context()) }()
	waitResponsive(t, next)
	if !newSent.Load() {
		t.Fatal("old channel timeout occupied every reply worker")
	}
}
func TestReplyOrderingWithinOneMessageSurvivesOtherMessageRecovery(t *testing.T) {
	f, _ := supplementFixture(t)
	failed := true
	var sent []string
	f.reply = func(_ context.Context, to, _ string, _ bool, body string) error {
		sent = append(sent, to+body)
		if to == "paired" && strings.Contains(body, "first") && failed {
			return p.ErrUnavailable
		}
		return nil
	}
	in, err := f.Normalize(event(t, "paired", "request"))
	if err != nil {
		t.Fatal(err)
	}
	if err = f.finishReplies(t.Context(), "paired-receipts", in, []replyMessage{{Text: "first", Source: sourceSystem}, {Text: "second", Source: sourceModel}}); err != nil {
		t.Fatal(err)
	}
	queueReceipt(t, f, "other-message", "other response")
	if err = f.ReceiptOnce(t.Context()); err == nil {
		t.Fatal("failure not reported")
	}
	if len(sent) != 2 || strings.Contains(strings.Join(sent, ""), "second") {
		t.Fatal("later part overtook uncertain first reply")
	}
	failed = false
	if err = f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 4 || !strings.Contains(sent[2], "first") || !strings.Contains(sent[3], "second") {
		t.Fatal("reply group order changed")
	}
}
func TestReceiptRotationReachesNewInputBeyondFailureBacklog(t *testing.T) {
	f, _ := supplementFixture(t)
	count := 0
	f.reply = func(_ context.Context, to, _ string, _ bool, _ string) error {
		if to == "fresh" {
			count++
			return nil
		}
		return p.ErrUnavailable
	}
	for i := range 129 {
		queueReceipt(t, f, fmt.Sprint("failed-", i), "old reply")
	}
	queueReceipt(t, f, "fresh", "new reply")
	_ = f.ReceiptOnce(t.Context())
	_ = f.ReceiptOnce(t.Context())
	if count != 1 {
		t.Fatal("first page of old failures starved newer input")
	}
}
func TestCorrectionDuringPlanningWithdrawsLateResultWithoutExecution(t *testing.T) {
	f, cl := supplementFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		if in.Text == "old project work" {
			close(entered)
			<-release
			return port.DialoguePlan{Dispatch: true}, nil
		}
		return port.DialoguePlan{ReplacePending: true, Clarification: "已撤回原请求，请继续说明。"}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "old-request", "old project work")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.DialogueOnce(t.Context()) }()
	<-entered
	if err := f.Accept(t.Context(), managementEvent(t, "correction", "取消前一条尚未执行的请求")); err != nil {
		t.Fatal(err)
	}
	next := make(chan error, 1)
	go func() { next <- f.DialogueOnce(t.Context()) }()
	waitResponsive(t, next)
	close(release)
	waitResponsive(t, done)
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := f.db.QueryRow("SELECT state FROM hb_feishu_dialogue WHERE id=?", p.Key(f.config.AppID, f.config.Routes[0].Origin.Tenant, "old-request")).Scan(&state); err != nil || state != "withdrawn" || cl.submissions != 0 || cl.calls != 0 {
		t.Fatal("late planning response revived withdrawn work", state, err)
	}
}
func TestControlSnapshotCannotRetargetNextTask(t *testing.T) {
	for _, kind := range []string{"stop", "cancel", "resume", "steer"} {
		t.Run(kind, func(t *testing.T) {
			f, cl := supplementFixture(t)
			if kind == "cancel" || kind == "resume" {
				cl.task.Result = &p.Result{Phase: "paused"}
			}
			f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
				cl.task.ID = "next-task"
				cl.task.Attempt = "next-attempt"
				argument := ""
				if kind == "steer" {
					argument = "new direction"
				}
				return port.DialoguePlan{Calls: []port.DialogueCall{{Name: kind, Argument: argument}}}, nil
			})
			if err := f.Accept(t.Context(), managementEvent(t, "control", "control original activity")); err != nil {
				t.Fatal(err)
			}
			if err := f.DialogueOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if cl.calls != 0 || cl.submissions != 0 {
				t.Fatal("delayed control targeted next task")
			}
		})
	}
}
func TestChangedWorkspaceDuringPlanningCannotRedirectOriginalRequest(t *testing.T) {
	f, cl := supplementFixture(t)
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		origin := f.config.Routes[0].Origin
		route := f.route(origin)
		f.workspaceBindings.Store(workspaceKey(origin, route.Target), p.WorkspaceBinding{Workspace: route.Workspace, Path: filepath.Join(f.config.StateDir, "changed-by-administrator")})
		return port.DialoguePlan{Dispatch: true}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "changing-binding", "work in the current project")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.submissions != 0 || cl.calls != 0 {
		t.Fatal("scope changed after planning, but request was redirected")
	}
}
func TestDelayedAcknowledgementAtomicDedupRestartAndUncertainSend(t *testing.T) {
	f, cl := supplementFixture(t)
	var ids, bodies []string
	failed := true
	transport := func(_ context.Context, _, id string, _ bool, body string) error {
		ids = append(ids, id)
		bodies = append(bodies, body)
		if failed {
			return p.ErrUnavailable
		}
		return nil
	}
	f.reply = transport
	e := event(t, "slow-input", "project request")
	if err := f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if err := f.AttentionOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var receipts int
	_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts").Scan(&receipts)
	if receipts != 0 {
		t.Fatal("fast message received redundant immediate acknowledgement")
	}
	ageAttention(t, f)
	if err := f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if err := f.AttentionOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	config := f.config
	_ = f.Close()
	f, err := Open(t.Context(), config, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	failed = false
	if err := f.AttentionOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 2 || ids[0] != ids[1] || bodies[0] != bodies[1] || !strings.Contains(bodies[0], "已收到") || strings.Contains(bodies[0], "已入队") || cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("acknowledgement duplicated, changed, or claimed execution")
	}
}
func TestIntakeAndResponseTimerCommitTogether(t *testing.T) {
	f, _ := supplementFixture(t)
	if _, err := f.db.Exec("CREATE TRIGGER reject_attention BEFORE INSERT ON hb_feishu_input_attention BEGIN SELECT RAISE(ABORT,'synthetic disk failure'); END"); err != nil {
		t.Fatal(err)
	}
	if err := f.Accept(t.Context(), event(t, "input", "request")); err == nil {
		t.Fatal("incomplete intake acknowledged")
	}
	var count int
	if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_ingress").Scan(&count); err != nil || count != 0 {
		t.Fatal("input committed without response tracking", err)
	}
}
func TestVisibleFastReplyAndFinalResultSuppressDelayedAcknowledgement(t *testing.T) {
	for _, mode := range []string{"receipt", "result", "late-receipt"} {
		t.Run(mode, func(t *testing.T) {
			f, cl := supplementFixture(t)
			sends := 0
			f.reply = func(context.Context, string, string, bool, string) error { sends++; return nil }
			if err := f.Accept(t.Context(), event(t, "input", "project request")); err != nil {
				t.Fatal(err)
			}
			in, err := f.Normalize(event(t, "input", "project request"))
			if err != nil {
				t.Fatal(err)
			}
			ageAttention(t, f)
			if mode == "late-receipt" {
				if err := f.AttentionOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "result" {
				cl.task.Request = in.Request
				d := p.Delivery{ID: "final", TaskID: cl.task.ID, Origin: in.Request.Origin, State: p.Succeeded, Result: &p.Result{OutputSource: "model", Output: json.RawMessage(`{"text":"final answer"}`)}}
				if err := f.Deliver(t.Context(), d); err != nil {
					t.Fatal(err)
				}
			} else {
				queueReceipt(t, f, "input", "quick response")
				if mode == "late-receipt" {
					if _, err := f.db.Exec("UPDATE hb_feishu_receipts SET done=1 WHERE id NOT LIKE 'attention:%'"); err != nil {
						t.Fatal(err)
					}
					sends = 1
				} else if err := f.ReceiptOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.AttentionOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := f.ReceiptOnce(t.Context()); err != nil || sends != 1 {
				t.Fatal("visible response followed by redundant intake notice", err, sends)
			}
		})
	}
}

func TestNaturalInputRespondsInEveryExecutionAndConfirmationState(t *testing.T) {
	for _, state := range []string{"queued", "running", "paused", "unknown", "waiting-session", "waiting-supplement", "model-failure", "unknown-management"} {
		t.Run(state, func(t *testing.T) {
			f, cl := supplementFixture(t)
			switch state {
			case "queued":
				cl.task.State = p.Queued
			case "paused":
				cl.task.Result = &p.Result{Phase: "paused"}
			case "unknown":
				cl.task.State = p.Unknown
			case "waiting-session":
				f.config.SessionPicker = true
				in, err := f.Normalize(event(t, "held", "old project"))
				if err != nil {
					t.Fatal(err)
				}
				raw, _ := json.Marshal(sessionPrompt{In: in})
				if _, err := f.db.Exec("INSERT INTO hb_feishu_session_prompts(id,scope,data,expires,initial_card) VALUES('pending-session',?,?,?,'')", sessionScope(in.Request), string(raw), time.Now().Add(time.Hour).Unix()); err != nil {
					t.Fatal(err)
				}
				if _, err := f.db.Exec("INSERT INTO hb_feishu_session_decisions(scope,prompt,state) VALUES(?,'pending-session','waiting')", sessionScope(in.Request)); err != nil {
					t.Fatal(err)
				}
			case "waiting-supplement":
				offer(t, f, "old-supplement", "old frozen content")
			case "unknown-management":
				if err := f.Accept(t.Context(), event(t, "old-unknown", "old operation")); err != nil {
					t.Fatal(err)
				}
				id := p.Key(f.config.AppID, f.config.Routes[0].Origin.Tenant, "old-unknown")
				if _, err := f.db.Exec("INSERT INTO hb_feishu_dialogue(id,state) VALUES(?,'applying')", id); err != nil {
					t.Fatal(err)
				}
				if _, err := f.db.Exec("UPDATE hb_feishu_ingress SET done=1 WHERE id=?", id); err != nil {
					t.Fatal(err)
				}
			}
			f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
				if state == "model-failure" {
					return port.DialoguePlan{}, p.ErrUnavailable
				}
				return port.DialoguePlan{Clarification: "已理解新消息，请继续补充。"}, nil
			})
			var fresh atomic.Bool
			f.reply = func(_ context.Context, to, _ string, _ bool, _ string) error {
				if to == "fresh" {
					fresh.Store(true)
				}
				return nil
			}
			f.selectionSender = func(_ context.Context, anchor, message, uuid string, _ bool, _ string) (string, error) {
				if anchor == "fresh" {
					fresh.Store(true)
				}
				return "synthetic-management-card", nil
			}
			if err := f.Accept(t.Context(), managementEvent(t, "fresh", "现在纠正一下")); err != nil {
				t.Fatal(err)
			}
			if err := f.DialogueOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := f.ReceiptOnce(t.Context()); err != nil || !fresh.Load() {
				t.Fatal("execution/confirmation state suppressed natural input", err)
			}
			if cl.submissions != 0 || cl.calls != 0 {
				t.Fatal("response replayed project or old side effect")
			}
		})
	}
}
func TestUnknownTaskQueryCannotControlActivityAppearingAfterPlanning(t *testing.T) {
	f, cl := supplementFixture(t)
	prior := cl.manage
	failed := true
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "ps" && failed {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return prior(op)
	}
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		failed = false
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "stop"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "unknown-control", "停止任务")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.calls != 0 {
		t.Fatal("failed planning snapshot authorized a later activity")
	}
}
func TestAttentionCannotReuseAnotherOriginsVisibleResponse(t *testing.T) {
	f, _ := supplementFixture(t)
	queueReceipt(t, f, "shared-synthetic-id", "old response")
	if _, err := f.db.Exec("UPDATE hb_feishu_receipts SET done=1"); err != nil {
		t.Fatal(err)
	}
	original := f.config.Routes[0].Origin
	foreign := original
	foreign.Actor = "another-actor"
	responded, err := f.inputResponded(t.Context(), "shared-synthetic-id", foreign)
	if err != nil || responded {
		t.Fatal("other origin suppressed this origin's acknowledgement", err)
	}
}

func TestBackgroundRetryDeadlineIsPerMessageAndPersistsAcrossRestart(t *testing.T) {
	f, cl := supplementFixture(t)
	oldCalls, newCalls := 0, 0
	failed := true
	var oldIDs []string
	transport := func(_ context.Context, to, id string, _ bool, _ string) error {
		if to == "old" {
			oldCalls++
			oldIDs = append(oldIDs, id)
			if failed {
				return p.ErrUnavailable
			}
		}
		if to == "fresh" {
			newCalls++
		}
		return nil
	}
	f.reply = transport
	queueReceipt(t, f, "old", "old response")
	for i := range 7 {
		if _, err := f.db.Exec("UPDATE hb_feishu_reply_retries SET retry_after=0"); err != nil {
			t.Fatal(err)
		}
		err := f.backgroundReceiptOnce(t.Context())
		var isolated *receiptSendError
		if !errors.Is(err, p.ErrUnavailable) || !errors.As(err, &isolated) {
			t.Fatal("send failure not isolated", i, err)
		}
	}
	var deadline int64
	if err := f.db.QueryRow("SELECT retry_after FROM hb_feishu_reply_retries").Scan(&deadline); err != nil || deadline <= time.Now().Add(25*time.Second).UnixMilli() {
		t.Fatal("failed message lacks capped retry deadline", err)
	}
	config := f.config
	_ = f.Close()
	f, err := Open(t.Context(), config, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	queueReceipt(t, f, "fresh", "new response")
	if err := f.backgroundReceiptOnce(t.Context()); err != nil || oldCalls != 7 || newCalls != 1 {
		t.Fatal("old retry deadline delayed new input or vanished on restart", err)
	}
	failed = false
	if err := f.ReceiptOnce(t.Context()); err != nil || oldCalls != 8 {
		t.Fatal("explicit recovery could not retry the same receipt", err)
	}
	for _, id := range oldIDs {
		if id != oldIDs[0] {
			t.Fatal("retry changed original UUID")
		}
	}
	if cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("backoff/recovery replayed project work")
	}
}

func TestBindingChangeAfterPlanningCannotRedirectAdmission(t *testing.T) {
	f, cl := supplementFixture(t)
	cl.task.State = p.Succeeded
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Dispatch: true}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "planned-work", "work in this directory")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	origin := f.config.Routes[0].Origin
	route := f.route(origin)
	f.workspaceBindings.Store(workspaceKey(origin, route.Target), p.WorkspaceBinding{Workspace: route.Workspace, Path: filepath.Join(f.config.StateDir, "changed-after-planning")})
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.submissions != 0 || cl.calls != 0 {
		t.Fatal("admission silently redirected a planned request")
	}
}
