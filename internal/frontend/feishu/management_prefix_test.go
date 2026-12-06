package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// Management fixtures use the actual public ingress marker. Ordinary events
// retain their ordinary routing, even when a planner is installed.
func managementEvent(t *testing.T, id, text string) *im.P2MessageReceiveV1 {
	t.Helper()
	return event(t, id, "/ "+text)
}

func TestExplicitManagementPrefixRoutesOnlyMarkedText(t *testing.T) {
	for _, tc := range []struct {
		name, text, kind, content string
	}{
		{"project", "检查构建问题", "submit", "检查构建问题"},
		{"management_words_are_project_text", "停止当前任务，然后切换模型", "submit", "停止当前任务，然后切换模型"},
		{"quoted_command", "解释 /target 和 /stop", "submit", "解释 /target 和 /stop"},
		{"code", "```sh\n/target laptop\n```", "submit", "```sh\n/target laptop\n```"},
		{"spaced_prefix", "/ 列出可用节点", "dialogue", "列出可用节点"},
		{"attached_prefix", "/切换到笔记本", "dialogue", "切换到笔记本"},
		{"leading_whitespace", " \n /\t查询当前模型  ", "dialogue", "查询当前模型"},
		{"single_routing_pass", "/ /target 是什么意思？", "dialogue", "/target 是什么意思？"},
		{"direct_command", "/help", "control", "/help"},
		{"empty_management", "/  ", "control", ""},
		{"history_command", "/history 5 总结", "submit", "/history 5 总结"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			cl := &fakeClient{}
			f := openTest(t, c, cl, nil)
			plans := 0
			f.planner = testPlanner(func(_ context.Context, input port.DialogueInput) (port.DialoguePlan, error) {
				plans++
				var metadata map[string]any
				_ = json.Unmarshal(input.Context, &metadata)
				if metadata["management_input_prefix"] != "/" {
					t.Fatal("planner cannot explain how to answer management clarifications")
				}
				if input.Text != tc.content {
					t.Fatal("management content rewritten", input.Text)
				}
				return port.DialoguePlan{Dispatch: true}, nil
			})
			ev := event(t, "routing-input", tc.text)
			for range 2 {
				if err := f.Accept(t.Context(), ev); err != nil {
					t.Fatal(err)
				}
			}
			var kind, raw string
			if err := f.db.QueryRow("SELECT kind,data FROM hb_feishu_ingress").Scan(&kind, &raw); err != nil || kind != tc.kind {
				t.Fatal("wrong ingress route", kind, err)
			}
			var in Inbound
			_ = json.Unmarshal([]byte(raw), &in)
			if in.Text != tc.content || tc.kind == "dialogue" && !in.Management {
				t.Fatal("routing intent not frozen")
			}
			if err := f.DialogueOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			expectedPlans := 0
			if tc.kind == "dialogue" {
				expectedPlans = 1
			}
			if plans != expectedPlans {
				t.Fatal("ordinary input or direct command invoked management model")
			}
			if tc.kind == "control" {
				if err := f.ControlOnce(t.Context()); err != nil || cl.submissions != 0 {
					t.Fatal("control fell through to project", err)
				}
			} else if tc.name != "history_command" {
				for range 2 {
					if err := f.SubmitOnce(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				var body struct {
					Text string `json:"text"`
				}
				_ = json.Unmarshal(cl.task.Request.Input, &body)
				if cl.submissions != 1 || body.Text != tc.content {
					t.Fatal("request replayed or routing marker reached project agent")
				}
			}
		})
	}
}

func TestManagementPrefixWithoutPlannerFailsClosedAndPlainTextStillWorks(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f := openTest(t, c, cl, nil)
	if err := f.Accept(t.Context(), managementEvent(t, "management-disabled", "切换执行节点")); err != nil {
		t.Fatal(err)
	}
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var body string
	if err := f.db.QueryRow("SELECT text FROM hb_feishu_receipts").Scan(&body); err != nil || !strings.Contains(body, "未启用管理模型") {
		t.Fatal("missing explicit management failure", err)
	}
	if err := f.Accept(t.Context(), event(t, "ordinary", "继续检查工程")); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 1 {
		t.Fatal("disabled management blocked ordinary project input", err)
	}
}

func TestManagementModelFailureDoesNotCaptureLaterPlainInput(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f := openTest(t, c, cl, nil)
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{}, p.ErrUnavailable
	})
	_ = f.Accept(t.Context(), managementEvent(t, "failed-management", "查询模型"))
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = f.Accept(t.Context(), event(t, "project", "继续当前工程任务"))
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || plans != 1 || cl.submissions != 1 {
		t.Fatal("failed management intercepted project or repeated inference", err)
	}
}

func TestLegacySavedManagementRouteSurvivesRestartAndDuplicateInput(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f, err := Open(t.Context(), c, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	ev := event(t, "legacy-input", "old unprefixed project request")
	in, _ := f.Normalize(ev)
	raw, _ := json.Marshal(in)
	id := p.Key(in.Request.Origin.App, in.Request.Origin.Tenant, in.Message)
	if err = f.acceptInput(t.Context(), id, "dialogue", string(raw)); err != nil {
		t.Fatal(err)
	}
	if _, err = f.db.Exec("INSERT INTO hb_feishu_dialogue(id,state,plan) VALUES(?,'planned',?)", id, `{"dispatch":true}`); err != nil {
		t.Fatal(err)
	}
	if _, err = f.db.Exec("INSERT INTO hb_feishu_dialogue_inputs(id,data) VALUES(?,?)", id, string(raw)); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	f, err = OpenWithPlanner(t.Context(), c, cl, nil, testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		t.Fatal("restart replayed original management inference")
		return port.DialoguePlan{}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Accept(t.Context(), ev); err != nil {
		t.Fatal(err)
	}
	var kind string
	_ = f.db.QueryRow("SELECT kind FROM hb_feishu_ingress WHERE id=?", id).Scan(&kind)
	if kind != "dialogue" {
		t.Fatal("upgrade reclassified a durable input")
	}
	if err = f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = f.SubmitOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cl.submissions != 1 || cl.task.Request.RequestID != in.Request.RequestID || cl.task.Request.Session != in.Request.Session {
		t.Fatal("original request replayed or changed scope")
	}
}
