package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/contextarchive"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type handoffClient struct {
	contextHook func(string) error
	fakeClient
	store                        *contextarchive.Store
	source                       p.Target
	sourcePath, destPath         string
	sourceResource, destResource string
	lostExport, lostImport       bool
	exports, imports             int
	tasks                        []p.Task
	controlsIDs                  map[string]bool
	emptyExport                  bool
}

func (c *handoffClient) Manage(ctx context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	if c.contextHook != nil {
		if err := c.contextHook(op.Action); err != nil {
			return p.AgentResponse{}, err
		}
	}
	var v any
	var err error
	scope := contextarchive.Scope(op, c.sourcePath)
	if op.Target != c.source {
		scope = contextarchive.Scope(op, c.destPath)
	}
	switch op.Action {
	case "context_info":
		v = map[string]any{"version": p.ContextVersion, "receive": true, "export": true}
	case "ps":
		v = c.tasks
	case "tasks_page":
		copy := append([]p.Task(nil), c.tasks...)
		for i := range copy {
			copy[i].Order = int64(i + 1)
		}
		v = p.TaskPage{Version: p.AgentVersion, Tasks: copy, Next: int64(len(copy)), Until: int64(len(copy)), Complete: true}
	case "session_busy":
		busy := false
		for _, t := range c.tasks {
			busy = busy || !t.State.Terminal() && t.Request.Target == op.Target
		}
		v = map[string]bool{"busy": busy}
	case "workspaces":
		path := c.sourcePath
		resource := c.sourceResource
		if op.Target != c.source {
			path = c.destPath
			resource = c.destResource
		}
		v = workspaceInfo{Workspace: op.Workspace, Path: path, Resource: resource}
	case "context":
		c.exports++
		var args struct{ Offset int }
		json.Unmarshal(op.Arguments, &args)
		if args.Offset == 0 {
			record, _ := json.Marshal(map[string]any{"type": "assistant/message", "text": strings.Repeat("原文中文<&>\n", 14000), "tool_result": "already edited file; do not repeat"})
			path := c.sourcePath
			if op.Target != c.source {
				path = c.destPath
			}
			var records []json.RawMessage
			if !c.emptyExport {
				records = []json.RawMessage{record}
			}
			v, err = c.store.Export(ctx, op.ID, scope, p.ContextSnapshot{Version: p.ContextVersion, Format: "synthetic-native", Workspace: op.Workspace, Path: path, Records: records})
		} else {
			v, err = c.store.Page(ctx, op.ID, "export", scope, args.Offset)
		}
		if c.lostExport {
			c.lostExport = false
			return p.AgentResponse{}, p.ErrUnavailable
		}
	case "context_import":
		c.imports++
		var page p.ContextPage
		if json.Unmarshal(op.Arguments, &page) != nil {
			return p.AgentResponse{}, p.ErrInvalid
		}
		v, err = c.store.Import(ctx, scope, page)
		if c.lostImport {
			c.lostImport = false
			return p.AgentResponse{}, p.ErrUnavailable
		}
	default:
		return p.AgentResponse{}, p.ErrUnsupported
	}
	if err != nil {
		return p.AgentResponse{}, err
	}
	b, _ := json.Marshal(v)
	return p.AgentResponse{Version: p.AgentVersion, Data: b}, nil
}
func (c *handoffClient) Get(_ context.Context, id string) (p.Task, error) {
	for _, t := range c.tasks {
		if t.ID == id {
			return t, nil
		}
	}
	return p.Task{}, p.ErrNotFound
}
func (c *handoffClient) Control(_ context.Context, id string, ctl p.Control) (p.ControlReceipt, error) {
	if c.controlsIDs == nil {
		c.controlsIDs = map[string]bool{}
	}
	if !c.controlsIDs[ctl.ID] {
		c.controls++
		c.controlsIDs[ctl.ID] = true
	}
	for i := range c.tasks {
		if c.tasks[i].ID == id {
			c.tasks[i].State = p.Cancelled
		}
	}
	var attempt string
	for _, t := range c.tasks {
		if t.ID == id {
			attempt = t.Attempt
		}
	}
	return p.ControlReceipt{TaskID: id, Attempt: attempt, Control: ctl, Status: "queued"}, nil
}
func handoffFixture(t *testing.T) (Config, *handoffClient) {
	t.Helper()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.AgentHandoff = true
	c.Routes[0].Targets = []p.ExecutionChoice{{ID: "next", Target: p.Target{Node: "new-node", Provider: "new-harness", Capability: "agent.new.v1"}}}
	db, e := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "native.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	store, e := contextarchive.Open(t.Context(), db)
	if e != nil {
		t.Fatal(e)
	}
	return c, &handoffClient{store: store, source: c.Routes[0].Target, sourcePath: c.Routes[0].Binding.Path, destPath: c.Routes[0].Binding.Path, sourceResource: "same-host-worktree", destResource: "same-host-worktree"}
}
func openHandoffFrontend(t *testing.T, c Config, cl *handoffClient) *Frontend {
	t.Helper()
	f, e := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	return f
}
func handoffState(t *testing.T, f *Frontend) string {
	t.Helper()
	var state string
	if e := f.db.QueryRow("SELECT state FROM hb_feishu_handoffs ORDER BY rowid DESC LIMIT 1").Scan(&state); e != nil {
		t.Fatal(e)
	}
	return state
}
func pumpHandoff(t *testing.T, f *Frontend) {
	t.Helper()
	for range 100 {
		if e := f.HandoffOnce(t.Context()); e != nil {
			t.Fatal(e)
		}
		state := handoffState(t, f)
		if state == "applied" || state == "blocked" || state == "cancelled" {
			return
		}
	}
	t.Fatal("handoff failed to converge")
}
func TestHandoffOfflinePagedLostAcksRestartFreshRecoveryAndNaturalInput(t *testing.T) {
	ctx := t.Context()
	c, cl := handoffFixture(t)
	f := openHandoffFrontend(t, c, cl)
	in, e := f.Normalize(event(t, "paused", "unfinished user goal"))
	if e != nil {
		t.Fatal(e)
	}
	cl.tasks = []p.Task{{ID: "paused-task", Attempt: "old-attempt", State: p.Running, Request: in.Request, Result: &p.Result{Phase: "paused"}}}
	cl.lostExport = true
	if e = f.Accept(ctx, event(t, "switch", "/agent next")); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if f.route(in.Request.Origin).Target != cl.source {
		t.Fatal("switched before archive")
	}
	pumpHandoff(t, f)
	if handoffState(t, f) != "blocked" || cl.controls != 1 {
		t.Fatal("paused task not pinned/cancelled")
	}
	// A fresh process can recover without the old agent or a planner/model.
	f.Close()
	f = openHandoffFrontend(t, c, cl)
	defer f.Close()
	if e = f.Accept(ctx, event(t, "recover-export", "/handoff recover")); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	cl.lostImport = true
	pumpHandoff(t, f)
	if handoffState(t, f) != "blocked" {
		t.Fatal("lost ack not retained")
	}
	if e = f.Accept(ctx, event(t, "new-message", "continue original work")); e != nil {
		t.Fatal(e)
	}
	if e = f.SubmitOnce(ctx); e != nil || cl.submissions != 0 {
		t.Fatal("early dispatch", e)
	}
	// Queries remain responsive while a handoff is blocked.
	if e = f.Accept(ctx, event(t, "status", "/handoff")); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	f.Close()
	f = openHandoffFrontend(t, c, cl)
	defer f.Close()
	if e = f.Accept(ctx, event(t, "recover-import", "/handoff recover")); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}

	pumpHandoff(t, f)
	if handoffState(t, f) != "applied" {
		t.Fatal("failed to recover")
	}
	if cl.submissions != 0 || cl.controls != 1 || cl.imports < 2 || cl.exports < 2 {
		t.Fatal("unexpected inference/control/recovery")
	}
	if e = f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if cl.submissions != 1 || cl.task.Request.Context == nil || cl.task.Request.Target == cl.source || cl.task.Request.WorkspacePath != cl.destPath {
		t.Fatal("missing frozen context/destination")
	}
	intro, tool, e := cl.store.Bind(ctx, port.Invocation{Task: cl.task})
	if e != nil || tool == nil || !strings.Contains(intro, "未截断") {
		t.Fatal("destination context unavailable", e)
	}
	var all strings.Builder
	for offset := 0; ; {
		b, _ := json.Marshal(map[string]int{"offset": offset})
		raw, e := tool.Call(ctx, port.ToolCall{Arguments: b})
		if e != nil {
			t.Fatal(e)
		}
		var v struct {
			Next, Total int
			Text        string
		}
		json.Unmarshal(raw, &v)
		all.WriteString(v.Text)
		if v.Next == v.Total {
			break
		}
		offset = v.Next
	}
	if !strings.Contains(all.String(), "unfinished user goal") || !strings.Contains(all.String(), "already edited file; do not repeat") {
		t.Fatal("lost unfinished input/native raw output")
	}
	other := in
	other.Request.Origin.Actor = "foreign"
	receipt := &dialogueReceipt{}
	if e = f.handoffControl(context.WithValue(ctx, dialogueReceiptKey{}, receipt), "foreign", other, nil); e != nil || !strings.Contains(receipt.Text, "尚无") {
		t.Fatal("foreign history leaked", e)
	}
}
func TestHandoffNaturalSwitchWaitsWithoutReplanningOrEarlyDispatch(t *testing.T) {
	c, cl := handoffFixture(t)
	f := openHandoffFrontend(t, c, cl)
	defer f.Close()
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "target", Argument: "next"}}, Dispatch: true}, nil
	})
	if e := f.Accept(t.Context(), managementEvent(t, "natural-switch", "切换到next然后继续")); e != nil {
		t.Fatal(e)
	}
	if e := f.DialogueOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if plans != 1 || cl.submissions != 0 {
		t.Fatal("replanned or dispatched")
	}
	if e := f.DialogueOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	pumpHandoff(t, f)
	if e := f.DialogueOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e := f.SubmitOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if plans != 1 || cl.submissions != 1 || cl.task.Request.Context == nil {
		t.Fatal("natural switch did not resume saved plan")
	}
}

func TestHandoffUnknownTaskAndCancelledCopyNeverSwitch(t *testing.T) {
	c, cl := handoffFixture(t)
	f := openHandoffFrontend(t, c, cl)
	defer f.Close()
	in, _ := f.Normalize(event(t, "unknown", "original"))
	cl.tasks = []p.Task{{ID: "unknown", Attempt: "attempt", Request: in.Request, State: p.Unknown}}
	f.Accept(t.Context(), event(t, "switch", "/agent next"))
	f.ControlOnce(t.Context())
	pumpHandoff(t, f)
	if handoffState(t, f) != "blocked" || cl.controls != 0 || f.route(in.Request.Origin).Target != cl.source {
		t.Fatal("unknown protection lost")
	}
	f.Accept(t.Context(), event(t, "abort", "/handoff cancel"))
	if e := f.ControlOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e := f.HandoffOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if handoffState(t, f) != "cancelled" || f.route(in.Request.Origin).Target != cl.source {
		t.Fatal("cancelled copy applied")
	}
}

func prepareHandoffWithQueuedInput(t *testing.T) (*Frontend, *handoffClient, string) {
	t.Helper()
	c, cl := handoffFixture(t)
	c.CardActions = true
	f := openHandoffFrontend(t, c, cl)
	original, _ := f.Normalize(event(t, "original-active", "unfinished original work"))
	task := p.Task{ID: "original-active-task", Attempt: "original-attempt", State: p.Running, Request: original.Request}
	cl.tasks = []p.Task{task}
	msg := event(t, "local-queued", "queued verbatim instruction\n保留  两个空格")
	if err := f.Accept(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	in, _ := f.Normalize(msg)
	id := p.Key(in.Request.Origin.App, in.Request.Origin.Tenant, in.Message)
	f.selectionSender = func(context.Context, string, string, string, bool, string) (string, error) { return "fake-card", nil }
	if err := f.stageSupplement(t.Context(), id, in, task, in.Text, true); err != nil {
		t.Fatal(err)
	}
	cl.tasks[0].Result = &p.Result{Phase: "paused"}
	if err := f.Accept(t.Context(), event(t, "switch-with-queue", "/agent next")); err != nil {
		t.Fatal(err)
	}
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	return f, cl, id
}
func TestHandoffPreservesDefaultQueueAndReleasesOnlyToDestination(t *testing.T) {
	f, cl, id := prepareHandoffWithQueuedInput(t)
	defer f.Close()
	var kind string
	var done bool
	if err := f.db.QueryRow("SELECT kind,done FROM hb_feishu_ingress WHERE id=?", id).Scan(&kind, &done); err != nil || !strings.HasPrefix(kind, "handoff_input:") || done {
		t.Fatal("unadmitted input not held", err)
	}
	if err := f.SupplementOnce(t.Context()); err != nil || cl.submissions != 0 {
		t.Fatal("queued input raced handoff", err)
	}
	pumpHandoff(t, f)
	if handoffState(t, f) != "applied" {
		t.Fatal("handoff did not apply")
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.submissions != 1 || cl.task.Request.Target == cl.source || cl.task.Request.Context == nil || string(cl.task.Request.Input) != `{"text":"queued verbatim instruction\n保留  两个空格"}` {
		t.Fatal("queued input lost, rewritten, or submitted to old agent")
	}
}
func TestHandoffCancelRestoresDefaultQueueAndCorrectionWithdrawsIt(t *testing.T) {
	for _, withdraw := range []bool{false, true} {
		t.Run(fmt.Sprint(withdraw), func(t *testing.T) {
			f, cl, id := prepareHandoffWithQueuedInput(t)
			defer f.Close()
			if withdraw {
				in, _ := f.Normalize(event(t, "withdraw", "/取消之前未执行的请求"))
				raw, _ := json.Marshal(in)
				f.db.Exec("INSERT INTO hb_feishu_ingress(id,kind,data) VALUES(?,'dialogue',?)", "withdraw-operation", string(raw))
				if err := f.replacePendingDialogue(t.Context(), "withdraw-operation", in); err != nil {
					t.Fatal(err)
				}
				if err := f.HandoffOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
			} else {
				in, _ := f.Normalize(event(t, "cancel-handoff", "/handoff cancel"))
				if err := f.handoffControl(t.Context(), "cancel-handoff", in, []string{"cancel"}); err != nil {
					t.Fatal(err)
				}
			}
			var state string
			f.db.QueryRow("SELECT state FROM hb_feishu_supplements ORDER BY rowid LIMIT 1").Scan(&state)
			expected := "queued"
			if withdraw {
				expected = "cancelled"
			}
			if state != expected || handoffState(t, f) != "cancelled" || cl.submissions != 0 || cl.controls != 0 {
				t.Fatal("cancellation revived or lost pending input")
			}
			var kind string
			var done bool
			f.db.QueryRow("SELECT kind,done FROM hb_feishu_ingress WHERE id=?", id).Scan(&kind, &done)
			if !done || !withdraw && kind != "submit" {
				t.Fatal("local queue not restored/withdrawn")
			}
		})
	}
}

func TestImportedHandoffSkipsAutomaticPickerAndExplicitResetClearsOnlyBinding(t *testing.T) {
	c, cl := handoffFixture(t)
	c.SessionPicker = true
	f := openHandoffFrontend(t, c, cl)
	defer f.Close()
	f.Accept(t.Context(), event(t, "switch", "/agent next"))
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	pumpHandoff(t, f)
	in, _ := f.Normalize(event(t, "next-input", "continue"))
	// No session discovery API is available in this fake. Imported history itself
	// is the selected context, so automatic picker must not hold the first turn.
	if waiting, err := f.ensureSessionSelection(t.Context(), "next-input", in, false); err != nil || waiting {
		t.Fatal("imported context blocked by native session picker", err)
	}
	if err := f.attachHandoff(t.Context(), &in); err != nil || in.Request.Context == nil {
		t.Fatal("archive not attached", err)
	}
	ref := *in.Request.Context
	if err := f.clearHandoffBinding(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	in.Request.Context = nil
	if err := f.attachHandoff(t.Context(), &in); err != nil || in.Request.Context != nil {
		t.Fatal("explicit reset reattached old memory", err)
	}
	var n int
	if err := f.db.QueryRow("SELECT count(*) FROM hb_context_archives WHERE id=?", ref.ID).Scan(&n); err != nil || n == 0 {
		t.Fatal("reset deleted durable archive", err)
	}
}

func TestCancelledHandoffIgnoresLateExportFailure(t *testing.T) {
	c, cl := handoffFixture(t)
	f := openHandoffFrontend(t, c, cl)
	defer f.Close()
	f.Accept(t.Context(), event(t, "switch", "/agent next"))
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for handoffState(t, f) != "export" {
		if err := f.HandoffOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	entered, release := make(chan struct{}), make(chan struct{})
	cl.contextHook = func(action string) error {
		if action == "context" {
			close(entered)
			<-release
			return p.ErrUnavailable
		}
		return nil
	}
	finished := make(chan error, 1)
	go func() { finished <- f.HandoffOnce(t.Context()) }()
	<-entered
	in, _ := f.Normalize(event(t, "cancel-late", "/handoff cancel"))
	if err := f.handoffControl(t.Context(), "cancel-late", in, []string{"cancel"}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	var warnings int
	if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_receipts WHERE text LIKE '%交接暂停%'").Scan(&warnings); err != nil {
		t.Fatal(err)
	}
	if handoffState(t, f) != "cancelled" || warnings != 0 || f.route(in.Request.Origin).Target != cl.source {
		t.Fatal("late export failure revived cancelled handoff or notified stale status")
	}
}

func TestHandoffRepeatedSwitchPreservesUnreadArchiveAndFailsClosed(t *testing.T) {
	for _, mode := range []string{"restart_and_binding_removed", "explicit_reset", "corrupt_digest", "foreign_scope"} {
		t.Run(mode, func(t *testing.T) {
			c, cl := handoffFixture(t)
			f := openHandoffFrontend(t, c, cl)
			defer func() { f.Close() }()
			if err := f.Accept(t.Context(), event(t, "first-switch", "/agent next")); err != nil {
				t.Fatal(err)
			}
			if err := f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			pumpHandoff(t, f)
			if handoffState(t, f) != "applied" {
				t.Fatal("first switch failed")
			}
			var firstID string
			if err := f.db.QueryRow("SELECT id FROM hb_feishu_handoffs ORDER BY rowid DESC LIMIT 1").Scan(&firstID); err != nil {
				t.Fatal(err)
			}
			prior, _, err := f.loadHandoff(t.Context(), firstID)
			if err != nil {
				t.Fatal(err)
			}
			store, err := contextarchive.Open(t.Context(), f.db)
			if err != nil {
				t.Fatal(err)
			}
			_, priorRaw, err := store.ReadAll(t.Context(), prior.ID, "export", handoffScope(prior.Source))
			if err != nil || len(priorRaw) <= 48<<10 {
				t.Fatal("fixture must require unread paged history", err)
			}
			// No inference has ever run on the intermediate target. Its native history
			// is empty and therefore cannot recover even a byte of the prior archive.
			cl.emptyExport = true
			if mode == "explicit_reset" {
				if err = f.clearHandoffBinding(t.Context(), prior.Destination); err != nil {
					t.Fatal(err)
				}
			}
			if err = f.Accept(t.Context(), event(t, "second-switch", "/agent default")); err != nil {
				t.Fatal(err)
			}
			if err = f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			var secondID string
			if err = f.db.QueryRow("SELECT id FROM hb_feishu_handoffs ORDER BY rowid DESC LIMIT 1").Scan(&secondID); err != nil {
				t.Fatal(err)
			}
			second, state, err := f.loadHandoff(t.Context(), secondID)
			if err != nil || state != "prepare" || second.ID == prior.ID {
				t.Fatal("second switch not persisted", state, err)
			}
			if (second.Previous == nil) != (mode == "explicit_reset") {
				t.Fatal("previous archive not frozen correctly")
			}
			switch mode {
			case "restart_and_binding_removed":
				// Once frozen, recovery must not depend on a later binding lookup.
				if err = f.clearHandoffBinding(t.Context(), prior.Destination); err != nil {
					t.Fatal(err)
				}
			case "corrupt_digest":
				second.Previous.Digest = strings.Repeat("0", 64)
				if err = f.saveHandoff(t.Context(), second, "prepare"); err != nil {
					t.Fatal(err)
				}
			case "foreign_scope":
				prior.Destination.Request.Origin.Actor = "another-actor"
				raw, _ := json.Marshal(prior)
				if _, err = f.db.Exec("UPDATE hb_feishu_handoffs SET data=? WHERE id=?", string(raw), prior.ID); err != nil {
					t.Fatal(err)
				}
			}
			f.Close()
			f = openHandoffFrontend(t, c, cl)
			pumpHandoff(t, f)
			bad := mode == "corrupt_digest" || mode == "foreign_scope"
			if bad {
				if handoffState(t, f) != "blocked" || f.route(second.Source.Request.Origin).Target != second.Source.Request.Target {
					t.Fatal("unverified prior archive changed route")
				}
			} else {
				if handoffState(t, f) != "applied" {
					t.Fatal("second switch failed")
				}
				store, err = contextarchive.Open(t.Context(), f.db)
				if err != nil {
					t.Fatal(err)
				}
				_, raw, e := store.ReadAll(t.Context(), second.ID, "export", handoffScope(second.Source))
				if e != nil {
					t.Fatal(e)
				}
				if mode == "explicit_reset" {
					if bytes.Contains(raw, []byte("already edited file")) {
						t.Fatal("reset archive was reintroduced")
					}
				} else if !bytes.HasPrefix(raw, priorRaw) {
					t.Fatal("original unread archive lost or rewritten")
				}
			}
			if cl.submissions != 0 || cl.controls != 0 {
				t.Fatal("handoff invoked an old or intermediate agent")
			}
		})
	}
}
