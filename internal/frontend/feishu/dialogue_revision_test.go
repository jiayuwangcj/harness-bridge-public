package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestDialogueCorrectionWithdrawsWaitingWorkAndObsoleteCard(t *testing.T) {
	f, cl, selections := pickerFixture(t)
	ctx := t.Context()
	f.config.Routes[0].Workspaces = []string{"smart-home"}
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "workspaces" {
			raw, _ := json.Marshal(workspaceInfo{Workspace: op.Workspace, Path: "/allowed/" + op.Workspace})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		}
		return base(op)
	}
	_ = f.Accept(ctx, event(t, "wrong-selection", "旧目录的待办"))
	if e := f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	oldPrompt, _ := currentPrompt(t, f)
	_ = f.SessionUIOnce(ctx)
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{ReplacePending: true, Calls: []port.DialogueCall{{Name: "workspace", Argument: "smart-home"}}}, nil
	})
	_ = f.Accept(ctx, managementEvent(t, "correct-selection", "之前选错了，改用 smart-home"))
	if e := f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if route := f.route(f.config.Routes[0].Origin); route.Workspace != "smart-home" || route.Binding.Path != "/allowed/smart-home" {
		t.Fatal("correction was blocked or misbound")
	}
	var state string
	_ = f.db.QueryRow("SELECT state FROM hb_feishu_session_prompts WHERE id=?", oldPrompt).Scan(&state)
	if state != "cancelled" {
		t.Fatal("obsolete card remained selectable")
	}
	_, _ = f.AcceptCard(ctx, pickerClick(t, f, oldPrompt, "1", "late-click"))
	_ = f.SessionChoiceOnce(ctx)
	_ = f.SubmitOnce(ctx)
	if cl.submissions != 0 || *selections != 0 {
		t.Fatal("withdrawn request or stale click executed")
	}
	var pending int
	_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_ingress WHERE done=0 AND kind IN ('dialogue','submit')").Scan(&pending)
	if pending != 0 {
		t.Fatal("correction silently became project work")
	}
}

func TestBlockedBindingReturnsReceiptAndAllowsFurtherNaturalMessages(t *testing.T) {
	f, cl, _ := pickerFixture(t)
	ctx := t.Context()
	_ = f.Accept(ctx, event(t, "held-project", "等待选择后的工程任务"))
	_ = f.SubmitOnce(ctx)
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		if in.Text == "查询当前设置" {
			return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "workspace"}}}, nil
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "workspace", Argument: "another-project"}}}, nil
	})
	for i, text := range []string{"切换到另一个目录", "查询当前设置"} {
		message := []string{"blocked-binding", "following-query"}[i]
		_ = f.Accept(ctx, managementEvent(t, message, text))
		if e := f.DialogueOnce(ctx); e != nil {
			t.Fatal(e)
		}
		var done bool
		_ = f.db.QueryRow("SELECT done FROM hb_feishu_ingress WHERE id=?", p.Key(f.config.AppID, f.config.Routes[0].Origin.Tenant, message)).Scan(&done)
		if !done {
			t.Fatal("management request remained indefinitely queued")
		}
	}
	if cl.submissions != 0 {
		t.Fatal("query admitted held project work")
	}
}

func TestDialogueContextIncludesScopedCorrectionsAndActualPaths(t *testing.T) {
	c := dialogueConfig(t)
	cl := dialogueClient(t, c)
	f, e := Open(t.Context(), c, cl, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Clarification: "请选择具体目录。"}, nil
	})
	_ = f.Accept(t.Context(), managementEvent(t, "first-question", "切换项目"))
	_ = f.DialogueOnce(t.Context())
	foreign, _ := f.Normalize(event(t, "foreign-message", "another-window-secret"))
	foreign.Request.Origin.Chat = "foreign-chat"
	raw, _ := json.Marshal(foreign)
	_, _ = f.db.Exec("INSERT INTO hb_feishu_ingress(id,kind,data) VALUES('foreign','dialogue',?)", string(raw))
	_ = f.Accept(t.Context(), managementEvent(t, "followup", "指的是另一个工程"))
	in, _ := f.Normalize(managementEvent(t, "followup", "指的是另一个工程"))
	id := p.Key(c.AppID, c.Routes[0].Origin.Tenant, "followup")
	context := string(f.dialogueContext(t.Context(), id, in))
	for _, want := range []string{"切换项目", "请选择具体目录", "/allowed/bridge-project", "authorized_workspace_paths"} {
		if !strings.Contains(context, want) {
			t.Fatal("missing follow-up context", want)
		}
	}
	for _, forbidden := range []string{"another-window-secret", "tenant-synthetic", "foreign-chat"} {
		if strings.Contains(context, forbidden) {
			t.Fatal("cross-window history or private identity leaked")
		}
	}
}

func TestDialogueRevisionPreservesUncertainAdmissionAndIsIdempotent(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "uncertain-admission"}[uncertain], func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			f, e := Open(t.Context(), c, &fakeClient{}, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			_ = f.Accept(t.Context(), event(t, "old", "旧工程请求"))
			oldID := p.Key(c.AppID, c.Routes[0].Origin.Tenant, "old")
			if uncertain {
				_, _ = f.db.Exec("INSERT INTO hb_feishu_admission_attempts(id) VALUES(?)", oldID)
			}
			_ = f.Accept(t.Context(), managementEvent(t, "revision", "撤销旧请求"))
			in, _ := f.Normalize(managementEvent(t, "revision", "撤销旧请求"))
			id := p.Key(c.AppID, c.Routes[0].Origin.Tenant, "revision")
			e = f.replacePendingDialogue(t.Context(), id, in)
			if uncertain && !errors.Is(e, p.ErrConflict) || !uncertain && e != nil {
				t.Fatal("uncertain admission treated as local work", e)
			}
			var done bool
			_ = f.db.QueryRow("SELECT done FROM hb_feishu_ingress WHERE id=?", oldID).Scan(&done)
			if done == uncertain {
				t.Fatal("incorrect withdrawal")
			}
			if !uncertain {
				_ = f.Accept(t.Context(), event(t, "newer", "新请求"))
				if e := f.replacePendingDialogue(t.Context(), id, in); e != nil {
					t.Fatal(e)
				}
				_ = f.db.QueryRow("SELECT done FROM hb_feishu_ingress WHERE id=?", p.Key(c.AppID, c.Routes[0].Origin.Tenant, "newer")).Scan(&done)
				if done {
					t.Fatal("replayed revision withdrew newer work")
				}
			}
		})
	}
}

func TestDialogueCorrectionKeepsAdmittedTasksAndForeignWindows(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.Routes[0].Workspaces = []string{"smart-home"}
	cl := dialogueClient(t, c)
	base := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "session_busy" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":true}`)}, nil
		}
		return base(op)
	}
	f, e := Open(t.Context(), c, cl, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	_ = f.Accept(t.Context(), event(t, "admitted", "已入队的任务"))
	_, _ = f.db.Exec("UPDATE hb_feishu_ingress SET task_id='known-task'")
	foreign, _ := f.Normalize(event(t, "foreign", "另一个窗口的待办"))
	foreign.Request.Origin.Actor = "another-actor"
	raw, _ := json.Marshal(foreign)
	_, _ = f.db.Exec("INSERT INTO hb_feishu_ingress(id,kind,data) VALUES('foreign','submit',?)", string(raw))
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{ReplacePending: true, Calls: []port.DialogueCall{{Name: "workspace", Argument: "smart-home"}}}, nil
	})
	_ = f.Accept(t.Context(), managementEvent(t, "revision", "改用另一个工程"))
	if e = f.DialogueOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	var pending int
	_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_ingress WHERE done=0").Scan(&pending)
	if pending != 2 || f.route(c.Routes[0].Origin).Workspace != c.Routes[0].Workspace || cl.controls != 0 {
		t.Fatal("revision affected an admitted task, busy binding or another origin")
	}
}

type pausedAdmission struct {
	*managedClient
	entered, release chan struct{}
}

func (c *pausedAdmission) Submit(ctx context.Context, r p.Request) (p.Task, error) {
	close(c.entered)
	<-c.release
	return c.managedClient.Submit(ctx, r)
}

func TestDialogueCorrectionDoesNotWithdrawInFlightAdmission(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &pausedAdmission{managedClient: dialogueClient(t, c), entered: make(chan struct{}), release: make(chan struct{})}
	f, e := Open(t.Context(), c, cl, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	_ = f.Accept(t.Context(), event(t, "project", "正在提交的请求"))
	done := make(chan error, 1)
	go func() { done <- f.SubmitOnce(t.Context()) }()
	<-cl.entered
	_ = f.Accept(t.Context(), managementEvent(t, "correction", "撤回之前的请求"))
	in, _ := f.Normalize(managementEvent(t, "correction", "撤回之前的请求"))
	id := p.Key(c.AppID, c.Routes[0].Origin.Tenant, "correction")
	revisionErr := f.replacePendingDialogue(t.Context(), id, in)
	close(cl.release)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	if !errors.Is(revisionErr, p.ErrConflict) || cl.submissions != 1 {
		t.Fatal("in-flight admission was reported as withdrawn", revisionErr)
	}
}

func TestDialogueClarificationPermitsInspectionButNeverMutation(t *testing.T) {
	for _, call := range []port.DialogueCall{{Name: "workspace"}, {Name: "status"}, {Name: "target"}} {
		if e := validateDialogue(port.DialoguePlan{ReplacePending: true, Calls: []port.DialogueCall{call}, Clarification: "授权目录中没有这个工程。"}); e != nil {
			t.Fatal("read-only clarification rejected", e)
		}
	}
	for _, call := range []port.DialogueCall{{Name: "workspace", Argument: "another"}, {Name: "stop"}, {Name: "reset"}, {Name: "inherit", Argument: "new"}} {
		if e := validateDialogue(port.DialoguePlan{Calls: []port.DialogueCall{call}, Clarification: "请确认。"}); !errors.Is(e, p.ErrInvalid) {
			t.Fatal("mutation mixed with a clarification")
		}
	}
}
