package feishu

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type fakeGroupFields struct {
	values                map[string]p.ConversationField
	reads, writes         int
	readError, writeError error
	afterWrite            func()
}

func (g *fakeGroupFields) ReadConversationField(_ context.Context, o p.Origin, field string) (p.ConversationField, error) {
	g.reads++
	if g.readError != nil {
		return p.ConversationField{}, g.readError
	}
	v := g.values[p.Key(p.Fingerprint(o), field)]
	v.Name = field
	return v, nil
}
func (g *fakeGroupFields) WriteConversationField(_ context.Context, o p.Origin, c p.ConversationChange, previous p.ConversationField) (p.ConversationField, error) {
	g.writes++
	v := p.ConversationField{Name: c.Field, Value: c.Value, Reference: "managed-section"}
	g.values[p.Key(p.Fingerprint(o), c.Field)] = v
	if g.afterWrite != nil {
		g.afterWrite()
	}
	return v, g.writeError
}

func groupInbound(t *testing.T, f *Frontend, id, chat, text string) Inbound {
	t.Helper()
	e := projectEvent(t, id, chat, "", text)
	if err := f.admitProjectGroup(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	return in
}

func TestGroupMetadataReadOnlyRecoveryAfterLostResponseAndRestart(t *testing.T) {
	for _, failure := range []string{"lost-response", "journal-save-failure"} {
		t.Run(failure, func(t *testing.T) {
			c := projectConfig(t)
			cl := projectClient(c)
			f := openProject(t, c, cl)
			remote := &fakeGroupFields{values: map[string]p.ConversationField{}, writeError: p.ErrUnavailable}
			f.groupFields = remote
			if failure == "journal-save-failure" {
				remote.writeError = nil
				remote.afterWrite = func() { _ = f.Close() }
			}
			in := groupInbound(t, f, "change-group-name", "group-a", "/group name HA 实验室")
			err := f.groupControl(t.Context(), "stable-change", in)
			if failure == "lost-response" && err != nil {
				t.Fatal(err)
			}
			if failure == "journal-save-failure" && err == nil {
				t.Fatal("expected local save failure")
			}
			_ = f.Close()
			f = openProject(t, c, cl)
			f.groupFields = remote
			opID := p.Key("group-operation", c.ID, "stable-change")
			var state string
			if err := f.db.QueryRowContext(t.Context(), "SELECT state FROM hb_feishu_group_operations WHERE id=?", opID).Scan(&state); err != nil || state != "unknown" {
				t.Fatal("unknown write lost", err)
			}
			other := groupInbound(t, f, "foreign-recovery", "group-b", "/group recover "+opID)
			before := remote.reads
			if err := f.groupControl(t.Context(), "foreign-recover", other); err != nil {
				t.Fatal(err)
			}
			if remote.reads != before {
				t.Fatal("cross-group recovery read remote operation")
			}
			second := in
			second.Text = "/group name Other name"
			if err := f.groupControl(t.Context(), "blocked-second-write", second); err != nil {
				t.Fatal(err)
			}
			if remote.writes != 1 {
				t.Fatal("unknown write replayed or overwritten")
			}
			recover := in
			recover.Text = "/group recover " + opID
			if err := f.groupControl(t.Context(), "new-agent-recovery", recover); err != nil {
				t.Fatal(err)
			}
			if err := f.db.QueryRowContext(t.Context(), "SELECT state FROM hb_feishu_group_operations WHERE id=?", opID).Scan(&state); err != nil || state != "succeeded" {
				t.Fatal("current desired state not reconciled", err)
			}
			if remote.writes != 1 || cl.submissions != 0 {
				t.Fatal("recovery replayed metadata or model")
			}
			if err := f.groupControl(t.Context(), "stable-change", in); err != nil || remote.writes != 1 {
				t.Fatal("duplicate ingress replayed update", err)
			}
		})
	}
}

func TestGroupMetadataFailureAndUnknownMismatchNeverPretendSuccess(t *testing.T) {
	c := projectConfig(t)
	f := openProject(t, c, projectClient(c))
	remote := &fakeGroupFields{values: map[string]p.ConversationField{}, readError: p.ErrForbidden}
	f.groupFields = remote
	in := groupInbound(t, f, "command", "group-a", "/group announcement 新的项目说明")
	if err := f.groupControl(t.Context(), "read-denied", in); err != nil || remote.writes != 0 {
		t.Fatal("read error allowed write", err)
	}
	remote.readError = nil
	remote.writeError = p.ErrUnavailable
	if err := f.groupControl(t.Context(), "write-lost", in); err != nil {
		t.Fatal(err)
	}
	delete(remote.values, p.Key(p.Fingerprint(groupRoot(in.Request.Origin)), "announcement"))
	recover := in
	recover.Text = "/group recover"
	if err := f.groupControl(t.Context(), "new-agent", recover); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := f.db.QueryRowContext(t.Context(), "SELECT state FROM hb_feishu_group_operations WHERE id=?", p.Key("group-operation", c.ID, "write-lost")).Scan(&state); err != nil || state != "unknown" || remote.writes != 1 {
		t.Fatal("mismatch fabricated recovery", err)
	}
}

func TestProjectStatusPanelIsStableAndUpdatesOnlyOnChanges(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "bind-command", "group-a", "/workspace")
	if err := f.selectWorkspace(t.Context(), "binding", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	creates, patches := 0, 0
	var uuid string
	f.groupPanel = func(_ context.Context, _ Inbound, message, key, body string) (string, error) {
		if message == "" {
			creates++
			uuid = key
		} else {
			patches++
			if message != "panel-message" || key != uuid {
				t.Fatal("panel replaced")
			}
		}
		if !strings.Contains(body, c.Routes[0].Workspace) {
			t.Fatal("panel omitted project")
		}
		return "panel-message", nil
	}
	if err := f.GroupPanelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	force := func() {
		_, err := f.db.ExecContext(t.Context(), "UPDATE hb_feishu_group_panels SET updated=0")
		if err != nil {
			t.Fatal(err)
		}
	}
	force()
	if err := f.GroupPanelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if creates != 1 || patches != 0 {
		t.Fatal("unchanged panel generated traffic")
	}
	thread := projectEvent(t, "task", "group-a", "work-thread", "do work")
	topic, err := f.Normalize(thread)
	if err != nil {
		t.Fatal(err)
	}
	task := p.Task{ID: "running-in-other-thread", Attempt: "attempt", State: p.Running, Request: topic.Request}
	if err := f.trackTask(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	force()
	if err := f.GroupPanelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if creates != 1 || patches != 1 || cl.submissions != 0 {
		t.Fatal("group state did not update same card")
	}
	_ = f.Close()
	f = openProject(t, c, cl)
	f.groupPanel = func(context.Context, Inbound, string, string, string) (string, error) {
		t.Fatal("restart duplicated unchanged panel")
		return "", nil
	}
	force()
	if err := f.GroupPanelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestProjectPanelLostInitialSendNeverCreatesDuplicateAfterRestart(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "bind-command", "group-a", "/workspace")
	if err := f.selectWorkspace(t.Context(), "binding", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	calls := 0
	f.groupPanel = func(context.Context, Inbound, string, string, string) (string, error) {
		calls++
		return "", p.ErrUnavailable
	}
	if err := f.GroupPanelsOnce(t.Context()); err == nil {
		t.Fatal("expected uncertain send")
	}
	_ = f.Close()
	f = openProject(t, c, cl)
	f.groupPanel = func(context.Context, Inbound, string, string, string) (string, error) { calls++; return "", nil }
	if err := f.GroupPanelsOnce(t.Context()); err != nil || calls != 1 {
		t.Fatal("lost panel send replayed", err)
	}
	var state, raw string
	if err := f.db.QueryRowContext(t.Context(), "SELECT state,data FROM hb_feishu_group_panels").Scan(&state, &raw); err != nil || state != "unknown" {
		t.Fatal("panel proof disappeared", err)
	}
	var original Inbound
	if json.Unmarshal([]byte(raw), &original) != nil || original.Request.Origin != in.Request.Origin || original.Message != in.Message {
		t.Fatal("lost source proof")
	}
}

func TestGroupNaturalLanguageUsesScopedHostCapability(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	remote := &fakeGroupFields{values: map[string]p.ConversationField{}}
	f.groupFields = remote
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "group", Argument: "name 工程群"}}}, nil
	})
	if err := f.Accept(t.Context(), projectEvent(t, "natural-group-name", "group-a", "", "/ 把这个群改名为工程群")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if plans != 1 || remote.writes != 1 || cl.submissions != 0 {
		t.Fatal("natural group command did not use independent host tool")
	}
}

func TestUnknownPanelAssociationChecksGroupAndNeverResendsCreation(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "bind-command", "group-a", "/workspace")
	if err := f.selectWorkspace(t.Context(), "binding", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(t.Context(), `CREATE TRIGGER fail_panel_ack BEFORE UPDATE ON hb_feishu_group_panels WHEN NEW.state='known' BEGIN SELECT RAISE(ABORT,'simulated_lost_local_ack'); END;`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	f.groupPanel = func(context.Context, Inbound, string, string, string) (string, error) {
		calls++
		return "visible-panel", nil
	}
	if err := f.GroupPanelsOnce(t.Context()); err == nil {
		t.Fatal("expected local ack failure")
	}
	if _, err := f.db.ExecContext(t.Context(), "UPDATE hb_feishu_group_panels SET updated=0"); err != nil {
		t.Fatal(err)
	}
	if err := f.GroupPanelsOnce(t.Context()); err != nil || calls != 1 {
		t.Fatal("unconfirmed send repeated before restart", err)
	}
	if _, err := f.db.ExecContext(t.Context(), "DROP TRIGGER fail_panel_ack"); err != nil {
		t.Fatal(err)
	}
	f.groupPanelLookup = func(_ context.Context, o p.Origin, ref string) error {
		if o != groupRoot(in.Request.Origin) || ref != "visible-panel" {
			return p.ErrForbidden
		}
		return nil
	}
	if err := f.associateGroupPanel(t.Context(), "wrong-message", in, "another-bot-or-group-message"); err != nil {
		t.Fatal(err)
	}
	var state string
	if err := f.db.QueryRowContext(t.Context(), "SELECT state FROM hb_feishu_group_panels").Scan(&state); err != nil || state != "creating" {
		t.Fatal("foreign message associated")
	}
	if err := f.associateGroupPanel(t.Context(), "new-agent-association", in, "visible-panel"); err != nil {
		t.Fatal(err)
	}
	f.groupPanel = func(_ context.Context, _ Inbound, message, _, _ string) (string, error) {
		if message != "visible-panel" {
			t.Fatal("recovery created another card")
		}
		return message, nil
	}
	if err := f.GroupPanelsOnce(t.Context()); err != nil || cl.submissions != 0 {
		t.Fatal("recovery reran task", err)
	}
}

func TestSlowGroupMetadataDoesNotBlockProjectInputOrStop(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "bind", "group-a", "/workspace")
	if err := f.selectWorkspace(t.Context(), "binding", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	remote := &fakeGroupFields{values: map[string]p.ConversationField{}, afterWrite: func() { close(started); <-release }}
	f.groupFields = remote
	metadata := groupInbound(t, f, "metadata", "group-a", "/group name Engineering")
	done := make(chan error, 1)
	go func() { done <- f.groupControl(t.Context(), "slow-metadata", metadata) }()
	<-started
	if err := f.Accept(t.Context(), projectEvent(t, "new-content", "group-a", "", "run the project task")); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 1 {
		t.Fatal("metadata blocked project input", err)
	}
	original := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "ps" {
			raw, _ := json.Marshal([]p.Task{cl.task})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		}
		return original(op)
	}
	if err := f.Accept(t.Context(), projectEvent(t, "stop", "group-a", "", "/stop")); err != nil {
		t.Fatal(err)
	}
	if err := f.ControlOnce(t.Context()); err != nil || cl.controls != 1 {
		t.Fatal("metadata blocked stop", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
