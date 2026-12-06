package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type fullQueueClient struct{ fakeClient }

func (c *fullQueueClient) Submit(context.Context, p.Request) (p.Task, error) {
	c.submissions++
	return p.Task{}, p.ErrQueueFull
}
func TestFrontendBacklogBoundsAndDuplicateReceipts(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.ScopePendingLimit = 1
	c.PendingLimit = 2
	cl := &fakeClient{}
	f := openTest(t, c, cl, func(context.Context, string, string, bool, string) error { return nil })
	for _, id := range []string{"first", "second", "second"} {
		if err := f.Accept(t.Context(), event(t, id, "synthetic work")); err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_ingress WHERE kind='submit' AND done=0").Scan(&count); err != nil || count != 1 {
		t.Fatal("backlog not bounded", count, err)
	}
	if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'overload:%'").Scan(&count); err != nil || count != 1 {
		t.Fatal("overload not durable/deduplicated", count, err)
	}
	if err := f.Accept(t.Context(), event(t, "stop", "/stop")); err != nil {
		t.Fatal(err)
	}
	if id, _, _, err := f.pending(t.Context(), "control"); err != nil || id == "" {
		t.Fatal("control rejected under backlog", err)
	}
	if cl.submissions != 0 {
		t.Fatal("admission invoked model")
	}
}
func TestSupplementsCountTowardBacklog(t *testing.T) {
	f, cl := supplementFixture(t)
	f.config.ScopePendingLimit = 1
	if err := f.Accept(t.Context(), event(t, "first-pending", "synthetic work")); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	} // retained supplement, ingress done
	if err := f.Accept(t.Context(), event(t, "second-pending", "other synthetic work")); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'overload:%'").Scan(&n); err != nil || n != 1 {
		t.Fatal("supplement bypassed backlog", n, err)
	}
	_ = cl
}
func TestCoordinatorFullQueueCompletesIngressWithWarning(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fullQueueClient{}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Accept(t.Context(), event(t, "full", "synthetic work")); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err = f.SubmitOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cl.submissions != 1 {
		t.Fatal("full queue retried inference", cl.submissions)
	}
	var text string
	if err = f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE id NOT LIKE 'attention:%'").Scan(&text); err != nil || !strings.Contains(text, "积压") {
		t.Fatal("no accurate rejection", err)
	}
}
func TestOperationTimeoutAndPanicDoNotBlockNewInput(t *testing.T) {
	for _, kind := range []string{"timeout", "panic"} {
		t.Run(kind, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			cl := &fakeClient{}
			f := openTest(t, c, cl, func(context.Context, string, string, bool, string) error { return nil })
			if err := f.Accept(t.Context(), event(t, "blocked", "synthetic work")); err != nil {
				t.Fatal(err)
			}
			err := f.runOperationWithin(t.Context(), "submit", 20*time.Millisecond, func(ctx context.Context) error {
				id, _, _, e := f.pending(ctx, "submit")
				if e != nil || id == "" {
					return p.ErrInvalid
				}
				if kind == "panic" {
					panic("secret upstream payload")
				}
				<-ctx.Done()
				return ctx.Err()
			})
			if err == nil {
				t.Fatal("worker failure hidden")
			}
			var isolated *inputOperationError
			if !errors.As(err, &isolated) {
				t.Fatal("failed row pauses other input")
			}
			if err = f.Accept(t.Context(), event(t, "next", "new synthetic work")); err != nil {
				t.Fatal(err)
			}
			id, _, _, err := f.pending(t.Context(), "submit")
			if err != nil || id == "" {
				t.Fatal("new input blocked behind failed row", err)
			}
			if err = f.diagnostics.write(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(c.StateDir, "diagnostics.json"))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "secret") {
				t.Fatal("upstream secret escaped")
			}
			var n int
			if err = f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'issue:%'").Scan(&n); err != nil || n != 1 {
				t.Fatal("warning absent or duplicated", n, err)
			}
			if err = f.recordInputIssue(t.Context(), "submit", &operationAttempt{ID: p.Key(c.AppID, c.Routes[0].Origin.Tenant, "blocked"), In: Inbound{}}, context.DeadlineExceeded); err != nil {
				t.Fatal(err)
			}
			if err = f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'issue:%'").Scan(&n); err != nil || n != 1 {
				t.Fatal("repeat issue duplicated")
			}
		})
	}
}
func TestDiagnosticCardsExposeSafeCauseAndRecovery(t *testing.T) {
	for _, code := range []string{"provider_context_limit", "provider_timeout", "provider_watchdog_timeout", "provider_stream_closed"} {
		task := p.Task{ID: "synthetic-task", Attempt: "synthetic-attempt", State: p.Unknown, Result: &p.Result{ErrorCode: code}}
		raw := renderTaskStatus(task, true)
		if !strings.Contains(raw, code) || !strings.Contains(raw, "核对状态") {
			t.Fatal("generic status hides cause/recovery", code)
		}
		var parsed any
		if json.Unmarshal([]byte(raw), &parsed) != nil {
			t.Fatal("invalid card")
		}
	}
}

func TestSilenceKeepsRunningStatusAndOnlyTimeoutQueuesDiagnostic(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "unresponsive", "unresponsive", "unknown", "unknown")
	for i := range 2 {
		cl.events[i].Result.ErrorCode = legacySilenceDiagnostic
		cl.events[i+2].Result = &p.Result{ErrorCode: "provider_watchdog_timeout"}
	}
	latest := cl.task
	latest.Result = cl.events[3].Result
	cl.task.Sequence, cl.task.State, cl.task.Result = 2, p.Running, cl.events[1].Result
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 2, 0, 0)
	var notices int
	if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts WHERE id GLOB 'diagnostic:*'").Scan(&notices); err != nil || notices != 0 {
		t.Fatalf("silence queued %d diagnostics: %v", notices, err)
	}
	card := renderTaskStatus(cl.task, true)
	if !strings.Contains(card, "运行中") || strings.Contains(card, "核对状态") || strings.Contains(card, legacySilenceDiagnostic) {
		t.Fatal("legacy silence rendered as an execution failure")
	}
	cl.task = latest
	for range 2 {
		if err := f.ProgressOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	assertLifecycle(t, f, 4, 0, 0)
	var text string
	if err := f.db.QueryRow("SELECT count(*), coalesce(max(text),'') FROM hb_feishu_receipts WHERE id GLOB 'diagnostic:*'").Scan(&notices, &text); err != nil || notices != 1 || !strings.Contains(text, "provider_watchdog_timeout") {
		t.Fatalf("expected one timeout notification, got %d: %v", notices, err)
	}
}

func TestOpenRetiresPendingLegacySilenceNotices(t *testing.T) {
	c, cl, _ := lifecycleFixture(t, "running")
	f := openLifecycle(t, c, cl, nil)
	for _, row := range []struct {
		id, code string
		done     int
	}{
		{"diagnostic:pending", legacySilenceDiagnostic, 0},
		{"diagnostic:sent", legacySilenceDiagnostic, 1},
		{"diagnostic:timeout", "provider_watchdog_timeout", 0},
	} {
		if _, err := f.db.Exec(`INSERT INTO hb_feishu_receipts(id,message,thread,text,request,done,source)
			VALUES(?,'anchor',0,?,'{}',?,'system_warning')`, row.id, "测试诊断\n诊断："+row.code+"\n任务：test", row.done); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLifecycle(t, c, cl, nil)
	for id, want := range map[string]int{"diagnostic:pending": receiptSuppressed, "diagnostic:sent": 1, "diagnostic:timeout": 0} {
		var done int
		if err := f.db.QueryRow("SELECT done FROM hb_feishu_receipts WHERE id=?", id).Scan(&done); err != nil || done != want {
			t.Fatalf("%s: got %d, want %d, error %v", id, done, want, err)
		}
	}
}

func TestDiagnosticOutboxSurvivesLostStatusCardAndFrontendRestart(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "running", "unknown")
	cl.events[1].Result = &p.Result{ErrorCode: "provider_stream_closed"}
	cl.task.Result = cl.events[1].Result
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec("UPDATE hb_feishu_task_views SET state='unknown'"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.ProgressOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'diagnostic:%'").Scan(&n); err != nil || n != 1 {
		t.Fatal("lost card suppressed failure notice", n, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLifecycle(t, c, cl, nil)
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'diagnostic:%'").Scan(&n); err != nil || n != 1 {
		t.Fatal("restart duplicated diagnostic", n, err)
	}
}
func TestPlannerPanicReleasesLocalGateWithoutReplayingModel(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	calls := 0
	planner := testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		calls++
		panic("private planner exception")
	})
	f, err := OpenWithPlanner(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil }, planner)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Accept(t.Context(), event(t, "planner-panic", "/ synthetic management")); err != nil {
		t.Fatal(err)
	}
	err = f.runOperation(t.Context(), "dialogue", f.DialogueOnce)
	if err == nil {
		t.Fatal("panic not reported")
	}
	busy := false
	f.dialogueActive.Range(func(any, any) bool { busy = true; return false })
	if busy {
		t.Fatal("panic leaked permanent active gate")
	}
	if _, err = f.db.Exec("UPDATE hb_feishu_ingress_issues SET retry_after=0"); err != nil {
		t.Fatal(err)
	}
	if err = f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatal("unconfirmed model request replayed", calls)
	}
}

func TestUrgentControlsBypassBlockedUsageRead(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &managedClient{}
	entered, release := make(chan struct{}), make(chan struct{})
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action != "usage" {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		close(entered)
		<-release
		return p.AgentResponse{}, p.ErrUnavailable
	}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Accept(t.Context(), event(t, "work", "synthetic work")); err != nil {
		t.Fatal(err)
	}
	if err = f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.Accept(t.Context(), event(t, "usage", "/usage")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.ordinaryControlsOnce(t.Context()) }()
	<-entered
	if err = f.Accept(t.Context(), event(t, "stop", "/stop task-synthetic")); err != nil {
		t.Fatal(err)
	}
	stop := make(chan error, 1)
	go func() { stop <- f.urgentControlsOnce(t.Context()) }()
	waitResponsive(t, stop)
	if cl.controls != 1 {
		t.Fatal("stop queued behind slow management read")
	}
	close(release)
	<-done
}

type pagingStatusClient struct {
	fakeClient
	tasks map[string]p.Task
	reads map[string]int
}

func (c *pagingStatusClient) Get(_ context.Context, id string) (p.Task, error) {
	c.reads[id]++
	return c.tasks[id], nil
}
func TestProgressPollingRotatesPastUnresolvedBacklog(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &pagingStatusClient{tasks: map[string]p.Task{}, reads: map[string]int{}}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.status = func(context.Context, p.Task, string, string, int64) (string, error) { return "synthetic-status", nil }
	for i := range 65 {
		id := fmt.Sprintf("task-%03d", i)
		req := p.Request{Origin: c.Routes[0].Origin, Target: c.Routes[0].Target, Workspace: c.Routes[0].Workspace, WorkspacePath: c.Routes[0].Binding.Path, Session: c.Routes[0].Session, RequestID: id}
		task := p.Task{ID: id, Attempt: "synthetic-attempt", State: p.Unknown, Request: req}
		cl.tasks[id] = task
		if err = f.trackTask(t.Context(), task); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		if err = f.ProgressOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(cl.reads) != 65 {
		t.Fatal("unresolved oldest views starved newer tasks", len(cl.reads))
	}
}
func TestLongQueueWaitHasOneDurableWarning(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f := openTest(t, c, cl, func(context.Context, string, string, bool, string) error { return nil })
	f.status = func(context.Context, p.Task, string, string, int64) (string, error) { return "synthetic-status", nil }
	req := p.Request{Origin: c.Routes[0].Origin, Target: c.Routes[0].Target, Workspace: c.Routes[0].Workspace, WorkspacePath: c.Routes[0].Binding.Path, Session: c.Routes[0].Session, RequestID: "waiting"}
	cl.task = p.Task{ID: "waiting-task", Attempt: "waiting-attempt", Request: req, State: p.Queued, Created: time.Now().Add(-3 * time.Minute)}
	if err := f.trackTask(t.Context(), cl.task); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := f.ProgressOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'queue-wait:%'").Scan(&n); err != nil || n != 1 {
		t.Fatal("missing/repeated queue wait warning", n, err)
	}
}

func TestIgnoredContextStillProducesWarningAndAllowsControl(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f := openTest(t, c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err := f.Accept(t.Context(), event(t, "ignored-context", "synthetic work")); err != nil {
		t.Fatal(err)
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- f.runOperationWithin(t.Context(), "submit", 20*time.Millisecond, func(ctx context.Context) error {
			id, _, _, err := f.pending(ctx, "submit")
			if err != nil || id == "" {
				return p.ErrInvalid
			}
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	deadline := time.Now().Add(2 * time.Second)
	var count int
	for time.Now().Before(deadline) {
		if err := f.db.QueryRow("SELECT COUNT(*) FROM hb_feishu_receipts WHERE id LIKE 'issue:%'").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if count != 1 {
		close(release)
		<-done
		t.Fatal("noncooperative call suppressed deadline warning")
	}
	if err := f.Accept(t.Context(), event(t, "help-while-stalled", "/help")); err != nil {
		t.Fatal(err)
	}
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("late return hid timeout", err)
	}
	var failures int
	if err := f.db.QueryRow("SELECT failures FROM hb_feishu_ingress_issues").Scan(&failures); err != nil || failures != 1 {
		t.Fatal("one operation timeout counted twice", failures, err)
	}
}
