package feishu

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestCompletedProjectFollowupKeepsBindingAfterRestartAndCannotSteer(t *testing.T) {
	f, cl := supplementFixture(t)
	cl.task.State = p.Succeeded
	cl.task.Result = &p.Result{Output: json.RawMessage(`{"text":"此前已确认数据导入中的重复记录原因。"}`)}
	original := cl.task.Request
	foreign := cl.task
	foreign.State = p.Running
	foreign.Request.Origin.Actor = "another-user"
	foreign.Request.Input = json.RawMessage(`{"text":"foreign-project-secret"}`)
	otherPath := cl.task
	otherPath.Request.WorkspacePath = "/other-authorized-path"
	otherPath.Result = &p.Result{Output: json.RawMessage(`{"text":"other-path-secret"}`)}
	prior := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "ps" {
			raw, _ := json.Marshal([]p.Task{foreign, otherPath, cl.task})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		}
		if op.Action == "status" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"workspace_path":"/synthetic","state":"idle"}`)}, nil
		}
		return prior(op)
	}
	config := f.config
	_ = f.Close()
	f, err := Open(t.Context(), config, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	text := "后续能否过滤重复记录，并保留正常数据？"
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		if in.Text != text || !strings.Contains(string(in.Context), "此前已确认") || strings.Contains(string(in.Context), "foreign-project-secret") || strings.Contains(string(in.Context), "other-path-secret") {
			t.Fatal("lost scoped engineering history or leaked a different context")
		}
		for _, tool := range in.Tools {
			if tool.Name == "steer" {
				t.Fatal("offered an active-task control after completion")
			}
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "status"}}, Dispatch: true}, nil
	})
	if err = f.Accept(t.Context(), managementEvent(t, "followup-after-upgrade", text)); err != nil {
		t.Fatal(err)
	}
	if err = f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var out struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(cl.task.Request.Input, &out)
	if cl.submissions != 1 || cl.calls != 0 || cl.task.Request.Session != original.Session || cl.task.Request.WorkspacePath != original.WorkspacePath || out.Text != text {
		t.Fatal("followup was lost, rewritten, reset or sent as a control")
	}
}

func TestPlannerCannotInvokeControlAbsentFromCurrentTaskCatalog(t *testing.T) {
	f, cl := supplementFixture(t)
	cl.task.State = p.Succeeded
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "steer", Argument: "invalid activity"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "invalid-stale-plan", "变更项目方案")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("unoffered control was executed or rewritten into a new task")
	}
}

func TestUnavailableTaskQueryCannotAdvertiseSteerOrClearBinding(t *testing.T) {
	f, cl := supplementFixture(t)
	prior := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "ps" {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return prior(op)
	}
	in, err := f.Normalize(event(t, "status-unavailable", "继续分析"))
	if err != nil {
		t.Fatal(err)
	}
	input := f.dialoguePlanningInput(t.Context(), "planning", in)
	for _, tool := range input.Tools {
		if tool.Name == "steer" {
			t.Fatal("unknown activity authorized an append control")
		}
	}
	var c struct {
		Execution dialogueTasks `json:"execution_context"`
	}
	_ = json.Unmarshal(input.Context, &c)
	if c.Execution.Available || f.route(in.Request.Origin).Binding == nil {
		t.Fatal("unknown task lookup invented state or discarded workspace")
	}
}
