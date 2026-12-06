package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type testPlanner func(context.Context, port.DialogueInput) (port.DialoguePlan, error)

func (f testPlanner) Plan(ctx context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
	return f(ctx, in)
}
func dialogueConfig(t *testing.T) Config {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.Routes[0].Binding = nil
	c.Routes[0].Targets = []p.ExecutionChoice{{ID: "laptop", Target: p.Target{Node: "laptop-node", Provider: "native-agent", Capability: "agent.native.v1"}, Workspaces: []string{"bridge-project"}}}
	return c
}
func dialogueClient(t *testing.T, c Config) *managedClient {
	t.Helper()
	cl := &managedClient{}
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Origin != c.Routes[0].Origin {
			t.Fatal("origin escaped")
		}
		var v any
		switch op.Action {
		case "session_busy":
			v = map[string]bool{"busy": false}
		case "workspaces":
			v = workspaceInfo{Workspace: op.Workspace, Path: "/allowed/" + op.Workspace}
		case "ps":
			v = []p.Task{cl.task}
		default:
			return p.AgentResponse{}, p.ErrUnsupported
		}
		raw, _ := json.Marshal(v)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	return cl
}
func TestDialogueUnboundSelectThenDispatchOriginalRequestAndRecover(t *testing.T) {
	ctx := t.Context()
	c := dialogueConfig(t)
	cl := dialogueClient(t, c)
	plans := 0
	failSend := true
	reply := func(context.Context, string, string, bool, string) error {
		if failSend {
			return p.ErrUnavailable
		}
		return nil
	}
	f, e := Open(ctx, c, cl, reply)
	if e != nil {
		t.Fatal(e)
	}
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		if !strings.Contains(string(in.Context), "bridge-project") || strings.Contains(string(in.Context), "tenant-synthetic") {
			t.Fatal("missing choices or leaked origin")
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "target", Argument: "laptop"}, {Name: "workspace", Argument: "bridge-project"}}, Dispatch: true}, nil
	})
	original := "使用笔记本的 bridge 工程，然后检查构建问题，保留这段原始指令。"
	if e = f.Accept(ctx, managementEvent(t, "natural-bind", original)); e != nil {
		t.Fatal(e)
	}
	if e = f.SubmitOnce(ctx); e != nil || cl.submissions != 0 {
		t.Fatal("bypassed management", e)
	}
	if e = f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if r := f.route(c.Routes[0].Origin); r.Binding == nil || r.Workspace != "bridge-project" || r.Target.Node != "laptop-node" {
		t.Fatal("binding not applied")
	}
	if e = f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	var input struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(cl.task.Request.Input, &input)
	if input.Text != original || cl.submissions != 1 || cl.task.Request.WorkspacePath != "/allowed/bridge-project" {
		t.Fatal("original request or actual path lost")
	}
	if e = f.ReceiptOnce(ctx); !errors.Is(e, p.ErrUnavailable) {
		t.Fatal("missing delivery failure")
	}
	f.Close()
	f, e = Open(ctx, c, cl, reply)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		t.Fatal("replanned during recovery")
		return port.DialoguePlan{}, nil
	})
	failSend = false
	if e = f.ReceiptOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if e = f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if plans != 1 || cl.submissions != 1 || f.route(c.Routes[0].Origin).Binding == nil {
		t.Fatal("replayed or lost binding")
	}
}
func TestDialogueFailedBindingAndInvalidPlanNeverDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		plan port.DialoguePlan
	}{
		{"unknown-path", port.DialoguePlan{Calls: []port.DialogueCall{{Name: "workspace", Argument: "/not-authorized"}}, Dispatch: true}},
		{"unknown-tool", port.DialoguePlan{Calls: []port.DialogueCall{{Name: "shell", Argument: "touch /tmp/no"}}, Dispatch: true}},
		{"blank-argument", port.DialoguePlan{Calls: []port.DialogueCall{{Name: "target", Argument: "   "}}}},
		{"control-plus-dispatch", port.DialoguePlan{Calls: []port.DialogueCall{{Name: "stop"}}, Dispatch: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			c := dialogueConfig(t)
			cl := dialogueClient(t, c)
			f, e := Open(ctx, c, cl, func(context.Context, string, string, bool, string) error { return nil })
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) { return tc.plan, nil })
			if e = f.Accept(ctx, managementEvent(t, "natural-invalid", "切换然后执行")); e != nil {
				t.Fatal(e)
			}
			for range 2 {
				if e = f.DialogueOnce(ctx); e != nil {
					t.Fatal(e)
				}
			}
			if e = f.SubmitOnce(ctx); e != nil {
				t.Fatal(e)
			}
			if cl.submissions != 0 || f.route(c.Routes[0].Origin).Binding != nil {
				t.Fatal("failed operation dispatched")
			}
		})
	}
}
func TestDialogueBusySwitchStopsRemainingSteps(t *testing.T) {
	ctx := t.Context()
	c := dialogueConfig(t)
	cl := dialogueClient(t, c)
	prior := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "session_busy" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":true}`)}, nil
		}
		return prior(op)
	}
	f, e := Open(ctx, c, cl, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "target", Argument: "laptop"}, {Name: "workspace", Argument: "bridge-project"}}, Dispatch: true}, nil
	})
	_ = f.Accept(ctx, managementEvent(t, "busy-natural", "切到笔记本并继续工程"))
	if e = f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if f.route(c.Routes[0].Origin).Target.Node == "laptop-node" || cl.submissions != 0 {
		t.Fatal("busy switch applied")
	}
}
func TestDialogueStopIndependentOfPendingSubmissionAndTaskExecution(t *testing.T) {
	ctx := t.Context()
	c := dialogueConfig(t)
	c.Routes[0].Binding = &p.WorkspaceBinding{Workspace: c.Routes[0].Workspace, Path: c.StateDir}
	cl := dialogueClient(t, c)
	cl.task = p.Task{ID: "active-synthetic", Request: p.Request{Origin: c.Routes[0].Origin, Target: c.Routes[0].Target, Workspace: c.Routes[0].Workspace, WorkspacePath: c.Routes[0].Binding.Path, Session: c.Routes[0].Session}, State: p.Running}
	f, e := Open(ctx, c, cl, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	// Model routing for the next message must bypass this unadmitted engineering request.
	_ = f.Accept(ctx, event(t, "stuck-submit", "长工程任务"))
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "stop"}}}, nil
	})
	_ = f.Accept(ctx, managementEvent(t, "natural-stop", "停止当前任务"))
	if e = f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if cl.controls != 1 || cl.submissions != 0 {
		t.Fatal("stop queued behind engineering work")
	}
}
func TestDialogueRestartNeverRepeatsUnconfirmedModelOrTool(t *testing.T) {
	for _, state := range []string{"planning", "applying"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			c := dialogueConfig(t)
			cl := dialogueClient(t, c)
			f, e := Open(ctx, c, cl, nil)
			if e != nil {
				t.Fatal(e)
			}
			f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
				t.Fatal("replayed unknown action")
				return port.DialoguePlan{}, nil
			})
			_ = f.Accept(ctx, managementEvent(t, "unknown-natural", "停止任务"))
			id := p.Key(c.AppID, c.Routes[0].Origin.Tenant, "unknown-natural")
			if _, e = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_dialogue(id,state) VALUES(?,?)", id, state); e != nil {
				t.Fatal(e)
			}
			f.Close()
			f, e = Open(ctx, c, cl, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
				t.Fatal("replayed after reopen")
				return port.DialoguePlan{}, nil
			})
			if e = f.DialogueOnce(ctx); e != nil {
				t.Fatal(e)
			}
			if cl.controls != 0 || cl.submissions != 0 {
				t.Fatal("replayed side effect")
			}
		})
	}
}
func TestDialoguePlannerIsolationAcrossOrigins(t *testing.T) {
	ctx := t.Context()
	c := dialogueConfig(t)
	second := c.Routes[0]
	second.Origin.Chat = "second-chat"
	second.Origin.Actor = "second-user"
	second.Session = "second-session"
	c.Routes = append(c.Routes, second)
	f, e := Open(ctx, c, &fakeClient{}, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var calls atomic.Int64
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return port.DialoguePlan{Clarification: "请选择工程目录。"}, nil
	})
	_ = f.Accept(ctx, managementEvent(t, "first-dialogue", "请看工程"))
	ev := managementEvent(t, "second-dialogue", "请看工程")
	ev.Event.Message.ChatId = new(second.Origin.Chat)
	ev.Event.Sender.SenderId.OpenId = new(second.Origin.Actor)
	_ = f.Accept(ctx, ev)
	done := make(chan error, 1)
	go func() { done <- f.DialogueOnce(ctx) }()
	<-entered
	if e = f.DialogueOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if calls.Load() != 2 {
		t.Fatal("one origin blocked another")
	}
	// Let the worker finish before the database is closed.
	release <- struct{}{}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
}
