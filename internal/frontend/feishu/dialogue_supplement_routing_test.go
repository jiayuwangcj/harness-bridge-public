package feishu

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func offeredAppend(input port.DialogueInput) *port.ToolDefinition {
	for _, tool := range input.Tools {
		if tool.Name == "append" {
			return &tool
		}
	}
	return nil
}
func TestSupplementPlanningExposesOnlyCurrentScopedActions(t *testing.T) {
	for _, state := range []string{"waiting", "undelivered", "expired", "chosen", "unknown", "unknown-queue", "done", "cancelled", "stale", "foreign"} {
		t.Run(state, func(t *testing.T) {
			f, cl := supplementFixture(t)
			pid := offer(t, f, "draft", "frozen project requirement")
			if err := f.SupplementUIOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			rowState := state
			choice := ""
			switch state {
			case "undelivered", "expired", "foreign":
				rowState = "waiting"
			case "unknown":
				choice = "append"
			case "unknown-queue":
				rowState = "unknown"
				choice = "queue"
			}
			if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET state=?,choice=?", rowState, choice); err != nil {
				t.Fatal(err)
			}
			if state == "expired" {
				if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET expires=?", time.Now().Add(-time.Minute).Unix()); err != nil {
					t.Fatal(err)
				}
			}
			if state == "undelivered" {
				if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET message='' "); err != nil {
					t.Fatal(err)
				}
			}
			in, err := f.Normalize(event(t, "next", "new project request"))
			if err != nil {
				t.Fatal(err)
			}
			if state == "foreign" {
				_, draft, _, _ := supplementDraft(t, f)
				draft.In.Request.Origin.Actor = "foreign-user"
				raw, _ := json.Marshal(draft)
				if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET data=?", string(raw)); err != nil {
					t.Fatal(err)
				}
			}
			input := f.dialoguePlanningInput(t.Context(), "plan", in)
			tool := offeredAppend(input)
			expected := []string{}
			switch state {
			case "waiting":
				expected = []string{"adjust " + pid, "cancel " + pid}
			case "undelivered":
				expected = []string{"cancel " + pid}
			case "unknown":
				expected = []string{"recover " + pid}
			}
			if len(expected) == 0 {
				if tool != nil {
					t.Fatal("offered obsolete/unowned supplement")
				}
				return
			}
			if tool == nil {
				t.Fatal("live scoped actions disappeared")
			}
			var schema struct {
				Properties struct {
					Argument struct {
						Enum []string `json:"enum"`
					} `json:"argument"`
				} `json:"properties"`
			}
			if err := json.Unmarshal(tool.Parameters, &schema); err != nil || len(schema.Properties.Argument.Enum) != len(expected) {
				t.Fatal("invalid action enum", err)
			}
			for _, argument := range expected {
				if !validPlanningTools(port.DialoguePlan{Calls: []port.DialogueCall{{Name: "append", Argument: argument}}}, input.Tools) {
					t.Fatal("valid frozen choice rejected", argument)
				}
			}
			for _, argument := range []string{"confirm", "confirm foreign-id", "recover", "new project request"} {
				if validPlanningTools(port.DialoguePlan{Calls: []port.DialogueCall{{Name: "append", Argument: argument}}}, input.Tools) {
					t.Fatal("unoffered argument authorized", argument)
				}
			}
			if cl.calls != 0 || cl.submissions != 0 {
				t.Fatal("planning executed work")
			}
		})
	}
}
func TestCompletedSupplementFollowupAfterRestartDispatchesOriginalInput(t *testing.T) {
	f, cl := supplementFixture(t)
	offer(t, f, "old-draft", "old requirement")
	if _, err := f.db.Exec("UPDATE hb_feishu_supplements SET state='done',choice='append'"); err != nil {
		t.Fatal(err)
	}
	cl.task.State = p.Succeeded
	original := cl.task.Request
	config := f.config
	_ = f.Close()
	f, err := Open(t.Context(), config, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	text := "已有结果没有按新规则过滤，调整逻辑并验证边界场景。"
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		t.Fatal("ordinary followup invoked management inference")
		return port.DialoguePlan{}, nil
	})
	if err := f.Accept(t.Context(), event(t, "project-followup", text)); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var body struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(cl.task.Request.Input, &body)
	if cl.submissions != 1 || cl.calls != 0 || body.Text != text || cl.task.Request.Session != original.Session || cl.task.Request.WorkspacePath != original.WorkspacePath {
		t.Fatal("followup lost, confirmed old content, or switched session")
	}
}
func TestStaleAppendPlanCannotExecuteOrBecomeNewEngineeringTask(t *testing.T) {
	f, cl := supplementFixture(t)
	cl.task.State = p.Succeeded
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "append", Argument: "confirm"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "stale-confirm-plan", "new project requirement")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := f.db.QueryRow("SELECT count(*) FROM hb_feishu_supplements").Scan(&count); err != nil || count != 0 || cl.calls != 0 || cl.submissions != 0 {
		t.Fatal("unoffered confirmation executed or fell through to engineering", err)
	}
}
func TestNaturalLanguageAdjustUsesFrozenQueuedText(t *testing.T) {
	f, cl := supplementFixture(t)
	pid := offer(t, f, "original-draft", "exact frozen text")
	if err := f.SupplementUIOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.planner = testPlanner(func(_ context.Context, input port.DialogueInput) (port.DialoguePlan, error) {
		if offeredAppend(input) == nil {
			t.Fatal("confirmation missing")
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "append", Argument: "adjust " + pid}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "explicit-confirmation", "确认追加这段内容")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SupplementOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cl.calls != 1 || cl.submissions != 0 {
		t.Fatal("explicit confirmation lost or replayed")
	}
	for _, control := range cl.seen {
		if !strings.Contains(string(control.Payload), "exact frozen text") || strings.Contains(string(control.Payload), "确认追加这段内容") {
			t.Fatal("confirmation replaced frozen content")
		}
	}
}
func TestSupplementPlanningReadFailureCannotInventConfirmation(t *testing.T) {
	f, _ := supplementFixture(t)
	if _, err := f.db.Exec("DROP TABLE hb_feishu_supplements"); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(event(t, "lookup-failed", "project followup"))
	if err != nil {
		t.Fatal(err)
	}
	if offeredAppend(f.dialoguePlanningInput(t.Context(), "plan", in)) != nil {
		t.Fatal("unavailable state invented a confirmation")
	}
}
