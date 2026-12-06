package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type lifecycleClient struct {
	fakeClient
	events      []p.Event
	err         error
	page, reads int
}

func (c *lifecycleClient) Events(_ context.Context, id string, after int64) ([]p.Event, error) {
	c.reads++
	if c.err != nil {
		return nil, c.err
	}
	var result []p.Event
	for _, e := range c.events {
		if e.Sequence > after {
			result = append(result, e)
		}
		if c.page > 0 && len(result) == c.page {
			break
		}
	}
	return result, nil
}

func TestLifecycleDoesNotAnnounceResumeAheadOfVerifiedSnapshot(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
	latest := cl.task
	cl.task.Sequence, cl.task.State, cl.task.Result = 1, p.Running, cl.events[0].Result
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 1, 1, 0)
	cl.task = latest
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 3, 2, 1)
}
func lifecycleFixture(t *testing.T, phases ...string) (Config, *lifecycleClient, p.Task) {
	t.Helper()
	config := configuration(filepath.Join(t.TempDir(), "front"))
	initial := p.Task{ID: "task", State: p.Queued, Request: p.Request{Origin: config.Routes[0].Origin, RequestID: "anchor", Workspace: config.Routes[0].Workspace, WorkspacePath: config.Routes[0].Binding.Path, Session: config.Routes[0].Session, Target: config.Routes[0].Target}}
	current := initial
	current.Attempt = "attempt"
	client := &lifecycleClient{}
	for i, phase := range phases {
		event := p.Event{TaskID: initial.ID, Attempt: current.Attempt, Sequence: int64(i + 1), State: p.Running, Result: &p.Result{Phase: phase}}
		switch phase {
		case "paused":
			event.Result.ErrorCode = "usageLimitExceeded"
		case "accepted":
			event.State = p.Accepted
		case "succeeded":
			event.State = p.Succeeded
		case "cancelled":
			event.State = p.Cancelled
		case "unknown":
			event.State = p.Unknown
			event.Result = nil
		}
		client.events = append(client.events, event)
		current.State, current.Sequence, current.Result = event.State, event.Sequence, event.Result
	}
	client.task = current
	return config, client, initial
}
func openLifecycle(t *testing.T, c Config, cl *lifecycleClient, reply Reply) *Frontend {
	t.Helper()
	f, err := Open(t.Context(), c, cl, reply)
	if err != nil {
		t.Fatal(err)
	}
	f.status = func(_ context.Context, _ p.Task, message, _ string, _ int64) (string, error) {
		if message == "" {
			message = "owned-status"
		}
		return message, nil
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}
func assertLifecycle(t *testing.T, f *Frontend, cursor int64, receipts, done int) {
	t.Helper()
	var seq int64
	var count, finished int
	if err := f.db.QueryRow("SELECT sequence FROM hb_feishu_lifecycle WHERE task_id='task'").Scan(&seq); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts WHERE id LIKE 'lifecycle:%'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow("SELECT done FROM hb_feishu_task_views WHERE task_id='task'").Scan(&finished); err != nil {
		t.Fatal(err)
	}
	if seq != cursor || count != receipts || finished != done {
		t.Fatalf("cursor=%d receipts=%d done=%d", seq, count, finished)
	}
}
func TestLifecycleFastPauseResumeSurvivesTerminalSnapshotAndRestart(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "accepted", "running", "paused", "paused", "running", "running", "succeeded")
	var bodies []string
	transport := func(_ context.Context, to, _ string, thread bool, body string) error {
		if to != "anchor" || !thread {
			t.Fatal("notification escaped original message/thread")
		}
		bodies = append(bodies, body)
		return nil
	}
	f := openLifecycle(t, c, cl, transport)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 7, 2, 1)
	_ = f.Close()
	f = openLifecycle(t, c, cl, transport)
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || !strings.Contains(bodies[0], "额度不足") || !strings.Contains(bodies[0], "自动继续") || !strings.Contains(bodies[0], "orange-50") || !strings.Contains(bodies[1], "已恢复执行") || !strings.Contains(bodies[1], "blue-50") {
		t.Fatal("important notifications missing/wrong severity", bodies)
	}
	for _, body := range bodies {
		if strings.Contains(body, "工作路径") || strings.Contains(body, "运行模型配置") {
			t.Fatal("metadata noise restored")
		}
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("poll/restart repeated notification or execution")
	}
}
func TestLifecycleUncertainSendKeepsPayloadUUIDAndRecoverReceiptsDoesNotReplayWork(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
	var bodies, ids []string
	fail := true
	transport := func(_ context.Context, _, id string, _ bool, body string) error {
		bodies = append(bodies, body)
		ids = append(ids, id)
		if fail {
			return p.ErrUnavailable
		}
		return nil
	}
	f := openLifecycle(t, c, cl, transport)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 3, 2, 1)
	_ = f.Close()
	f = openLifecycle(t, c, cl, transport)
	fail = false
	if err := f.recoverReceipts(t.Context(), "recovery-request", Inbound{Request: initial.Request, Message: "recovery-anchor"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 3 || bodies[0] != bodies[1] || ids[0] != ids[1] {
		t.Fatal("uncertain send changed UUID/payload or reordered resume")
	}
	if cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("notification recovery replayed execution")
	}
}
func TestLifecycleHistoryFailureCannotFinishTrackingOrLoseTransition(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
	cl.err = p.ErrUnavailable
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 0, 0, 0)
	_ = f.Close()
	cl.err = nil
	f = openLifecycle(t, c, cl, nil)
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 3, 2, 1)
}
func TestLifecyclePagedHistoryFinishesOnlyAfterCatchup(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "accepted", "paused", "running", "succeeded")
	cl.page = 2
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 2, 1, 0)
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 4, 2, 1)
}
func TestLifecycleRejectsForeignAndGappedHistoryAtomically(t *testing.T) {
	for _, mutation := range []string{"task", "attempt", "gap", "order", "session", "origin", "target", "path"} {
		t.Run(mutation, func(t *testing.T) {
			c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
			f := openLifecycle(t, c, cl, nil)
			if err := f.trackTask(t.Context(), initial); err != nil {
				t.Fatal(err)
			}
			switch mutation {
			case "task":
				cl.events[1].TaskID = "foreign"
			case "attempt":
				cl.events[1].Attempt = "foreign"
			case "gap":
				cl.events[1].Sequence = 3
			case "order":
				cl.events[1], cl.events[2] = cl.events[2], cl.events[1]
			case "session":
				cl.task.Request.Session = "foreign"
			case "origin":
				cl.task.Request.Origin.Actor = "foreign"
			case "target":
				cl.task.Request.Target.Provider = "foreign"
			case "path":
				cl.task.Request.WorkspacePath = "/foreign"
			}
			if err := f.ProgressOnce(t.Context()); err == nil && (mutation == "task" || mutation == "attempt" || mutation == "gap" || mutation == "order") {
				t.Fatal("foreign/gapped history admitted")
			}
			var receipts int
			if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts").Scan(&receipts); err != nil || receipts != 0 {
				t.Fatal("partial/foreign notice committed", err)
			}
			var cursor int64
			if err := f.db.QueryRow("SELECT sequence FROM hb_feishu_lifecycle").Scan(&cursor); err != nil || cursor != 0 {
				t.Fatal("invalid history advanced cursor", err)
			}
		})
	}
}
func TestLifecycleCursorAndReceiptsCommitTogether(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec("CREATE TRIGGER reject_cursor BEFORE UPDATE ON hb_feishu_lifecycle BEGIN SELECT RAISE(ABORT,'synthetic disk failure'); END"); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err == nil {
		t.Fatal("write failure ignored")
	}
	assertLifecycle(t, f, 0, 0, 0)
	if _, err := f.db.Exec("DROP TRIGGER reject_cursor"); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 3, 2, 1)
}
func TestLifecycleMigrationResumesKnownPauseWithoutReplayingHistoricalNotices(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "accepted", "running", "paused", "running", "succeeded")
	f := openLifecycle(t, c, cl, nil)
	previous := cl.task
	previous.State = p.Running
	previous.Sequence = 3
	previous.Result = cl.events[2].Result
	raw, _ := json.Marshal(previous)
	if _, err := f.db.Exec("INSERT INTO hb_feishu_task_views(task_id,expires,data) VALUES('task',0,?)", string(raw)); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 5, 1, 1)
	if _, err := f.db.Exec("DELETE FROM hb_feishu_lifecycle"); err != nil {
		t.Fatal(err)
	}
	// Already completed historical views remain quiet after an upgrade.
	initial.ID = "historical"
	initial.State = p.Succeeded
	raw, _ = json.Marshal(initial)
	if _, err := f.db.Exec("INSERT INTO hb_feishu_task_views(task_id,expires,done,data) VALUES('historical',0,1,?)", string(raw)); err != nil {
		t.Fatal(err)
	}
	reads := cl.reads
	if err := f.ProgressOnce(t.Context()); err != nil || cl.reads != reads {
		t.Fatal("upgrade replayed completed task history", err)
	}
}
func TestLifecyclePauseCancellationAndUnknownDoNotClaimRecovery(t *testing.T) {
	for _, end := range []string{"cancelled", "unknown"} {
		t.Run(end, func(t *testing.T) {
			c, cl, initial := lifecycleFixture(t, "paused", end)
			f := openLifecycle(t, c, cl, nil)
			if err := f.trackTask(t.Context(), initial); err != nil {
				t.Fatal(err)
			}
			if err := f.ProgressOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts WHERE text LIKE '%已恢复执行%'").Scan(&count); err != nil || count != 0 {
				t.Fatal("unproven recovery notification", err)
			}
		})
	}
}
func TestLifecycleMultipleQuotaEpisodesAndRenderExplanations(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "paused", "running", "paused", "running", "succeeded")
	cl.events[3].Result.ErrorCode = "rateLimitExceeded"
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 6, 4, 1)
	for _, code := range []string{"usageLimitExceeded", "rateLimitExceeded", "unknown"} {
		task := initial
		task.State = p.Running
		task.Result = &p.Result{Phase: "paused", ErrorCode: code}
		raw := renderTaskStatus(task, true)
		if !strings.Contains(raw, "orange-50") || !strings.Contains(raw, "取消任务") || strings.Contains(raw, "调整方向") {
			t.Fatal("pause status controls/severity changed")
		}
		if code != "unknown" && !strings.Contains(raw, "自动继续") {
			t.Fatal("pause hides automatic recovery")
		}
		if code == "unknown" && strings.Contains(raw, "自动继续") {
			t.Fatal("invented automatic recovery for unknown pause")
		}
	}
}
func TestLifecycleExpiredUncertainNoticeNeverResendsOrReplays(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
	calls := 0
	f := openLifecycle(t, c, cl, func(context.Context, string, string, bool, string) error { calls++; return p.ErrUnavailable })
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err == nil {
		t.Fatal("uncertain send lost")
	}
	if _, err := f.db.Exec("UPDATE hb_feishu_sent SET first_attempt=0"); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err == nil || calls != 1 {
		t.Fatal("expired UUID resent", err)
	}
	if cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("expired delivery replayed execution")
	}
}

func TestLifecycleRecoveryFromAnotherWindowCannotDrainOriginalNotices(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "paused", "running", "succeeded")
	other := c.Routes[0]
	other.Origin.Thread = "other-thread"
	c.Routes = append(c.Routes, other)
	calls := 0
	f := openLifecycle(t, c, cl, func(context.Context, string, string, bool, string) error { calls++; return nil })
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	foreign := initial.Request
	foreign.Origin = other.Origin
	if err := f.recoverReceipts(t.Context(), "other-recovery", Inbound{Request: foreign, Message: "other-anchor"}, nil); err != nil || calls != 0 {
		t.Fatal("another window drained original notices", err)
	}
	if err := f.recoverReceipts(t.Context(), "original-recovery", Inbound{Request: initial.Request, Message: "anchor"}, nil); err != nil || calls != 2 {
		t.Fatal("original window could not recover notices", err)
	}
	if cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("window recovery replayed execution")
	}
}

func TestModelCommentaryIsDurableScopedAndQuietOnInternalProgress(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "running", "running", "running", "running", "succeeded")
	cl.events[0].Result.Progress = "private technical status"
	cl.events[1].Result.OutputSource, cl.events[1].Result.Progress = "model", "Checking the synthetic workspace."
	cl.events[2].Result.OutputSource, cl.events[2].Result.Progress = "model", "Checking the synthetic workspace."
	cl.events[3].Result.OutputSource, cl.events[3].Result.Progress = "system", "private system detail"
	cl.events[4].Result.OutputSource, cl.events[4].Result.Progress = "model", "Final answer is delivered separately."
	terminal := cl.task
	cl.task.State, cl.task.Sequence, cl.task.Result = p.Running, 4, cl.events[3].Result
	other := c.Routes[0]
	other.Origin.Thread = "other-thread"
	c.Routes = append(c.Routes, other)
	var bodies, ids []string
	fail := true
	transport := func(_ context.Context, to, id string, thread bool, body string) error {
		if !strings.Contains(body, "Checking the synthetic workspace.") {
			return nil // Recovery's own management receipt is independent.
		}
		if to != "anchor" || !thread {
			t.Fatal("commentary escaped original anchor")
		}
		bodies, ids = append(bodies, body), append(ids, id)
		if fail {
			return p.ErrUnavailable
		}
		return nil
	}
	f := openLifecycle(t, c, cl, transport)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 4, 1, 0)
	var source string
	if err := f.db.QueryRow("SELECT source FROM hb_feishu_receipts WHERE id LIKE 'lifecycle:%'").Scan(&source); err != nil || source != string(sourceModel) {
		t.Fatal("commentary presented as system", err)
	}
	if err := f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	_ = f.Close()
	f = openLifecycle(t, c, cl, transport)
	foreign := initial.Request
	foreign.Origin = other.Origin
	if err := f.recoverReceipts(t.Context(), "foreign-recovery", Inbound{Request: foreign, Message: "foreign-anchor"}, nil); err != nil || len(bodies) != 1 {
		t.Fatal("foreign recovery drained commentary", err)
	}
	fail = false
	if err := f.recoverReceipts(t.Context(), "fresh-manager", Inbound{Request: initial.Request, Message: "anchor"}, nil); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || bodies[0] != bodies[1] || ids[0] != ids[1] || !strings.Contains(bodies[0], "Checking the synthetic workspace.") || strings.Contains(bodies[0], "blue-50") || strings.Contains(bodies[0], "private") || strings.Contains(bodies[0], "Final answer") {
		t.Fatal("commentary payload changed or leaked internal content")
	}
	cl.task = terminal
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 5, 1, 1)
	if err := f.ReceiptOnce(t.Context()); err != nil || len(bodies) != 2 || cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("commentary recovery repeated execution/delivery", err)
	}
}

func TestModelProgressDigestRollsBackWithCursor(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "running", "running", "succeeded")
	for i := 0; i < 2; i++ {
		cl.events[i].Result.OutputSource, cl.events[i].Result.Progress = "model", "Checking the synthetic workspace."
	}
	cl.page = 1
	terminal := cl.task
	cl.task.State, cl.task.Sequence, cl.task.Result = p.Running, 2, cl.events[1].Result
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec("CREATE TRIGGER reject_progress_cursor BEFORE UPDATE ON hb_feishu_lifecycle BEGIN SELECT RAISE(ABORT,'synthetic disk failure'); END"); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err == nil {
		t.Fatal("cursor failure ignored")
	}
	assertLifecycle(t, f, 0, 0, 0)
	var n int
	if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_model_progress").Scan(&n); err != nil || n != 0 {
		t.Fatal("digest committed without receipt", err)
	}
	if _, err := f.db.Exec("DROP TRIGGER reject_progress_cursor"); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 1, 1, 0)
	_ = f.Close()
	f = openLifecycle(t, c, cl, nil)
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 2, 1, 0)
	cl.task = terminal
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 3, 1, 1)
}

func TestCompletedTaskDoesNotReplayHistoricalCommentary(t *testing.T) {
	c, cl, initial := lifecycleFixture(t, "running", "succeeded")
	cl.events[0].Result.OutputSource, cl.events[0].Result.Progress = "model", "Old commentary."
	f := openLifecycle(t, c, cl, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertLifecycle(t, f, 2, 0, 1)
}
