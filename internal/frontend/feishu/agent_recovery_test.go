package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestEveryBotFreshManagementAgentRecoversFailedCallAndStartsFreshSession(t *testing.T) {
	for _, instance := range []string{"botfather-instance", "ha-instance"} {
		t.Run(instance, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			c.ID = instance
			c.Routes[0].Origin.Frontend = instance
			cl := &managedClient{}
			busy, reconciles, resets := true, 0, 0
			cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
				if op.Origin != c.Routes[0].Origin {
					t.Fatal("recovery escaped instance")
				}
				var data any
				switch op.Action {
				case "ps":
					data = []p.Task{{ID: "old-task", State: p.Unknown}}
				case "workspaces":
					data = map[string]string{"workspace": c.Routes[0].Workspace, "path": c.StateDir}
				case "session_busy":
					data = map[string]bool{"busy": busy}
				case "reconcile":
					reconciles++
					busy = false
					data = map[string]string{"message": "原结果核对完成"}
				case "session_select":
					if busy {
						t.Fatal("reset before reconciliation")
					}
					resets++
					data = map[string]bool{"new": true}
				default:
					return p.AgentResponse{}, p.ErrUnsupported
				}
				raw, _ := json.Marshal(data)
				return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
			}
			f, err := Open(t.Context(), c, cl, nil)
			if err != nil {
				t.Fatal(err)
			}
			f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
				return port.DialoguePlan{}, p.ErrUnavailable
			})
			if err := f.Accept(t.Context(), managementEvent(t, "old-planner-failure", "之前的工程任务失败了")); err != nil {
				t.Fatal(err)
			}
			if err := f.DialogueOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
			var recoveryReply bool
			f, err = Open(t.Context(), c, cl, func(_ context.Context, to, uuid string, thread bool, text string) error {
				if to == "old-planner-failure" {
					return p.ErrUnavailable
				}
				if to == "fresh-recovery" {
					recoveryReply = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
				found := false
				for _, tool := range in.Tools {
					found = found || tool.Name == "recover"
				}
				if !found {
					t.Fatal("fresh planner has no recovery tool")
				}
				return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "recover", Argument: "reconcile old-task"}, {Name: "recover", Argument: "new"}}}, nil
			})
			if err := f.Accept(t.Context(), managementEvent(t, "fresh-recovery", "核对原任务的真实结果，然后用新 agent，别重跑原任务")); err != nil {
				t.Fatal(err)
			}
			if err := f.DialogueOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			_ = f.ReceiptOnce(t.Context())
			if reconciles != 1 || resets != 1 || cl.submissions != 0 || !recoveryReply {
				t.Fatal("fresh agent blocked by old failure or replayed project", reconciles, resets, recoveryReply)
			}
		})
	}
}
func TestRecoveryInspectionAndReplyBypassOldExpiredDelivery(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := dialogueClient(t, c)
	var reply bool
	f, err := Open(t.Context(), c, cl, func(_ context.Context, to, _ string, _ bool, text string) error {
		if to == "recovery-inspect" {
			reply = true
			if !strings.Contains(text, "恢复选项") {
				t.Fatal("missing recovery report")
			}
			return nil
		}
		return p.ErrUnavailable
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	in, err := f.Normalize(event(t, "old-message", "/help"))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.finish(t.Context(), "old-receipt", in, "old"); err != nil {
		t.Fatal(err)
	}
	_ = f.ReceiptOnce(t.Context())
	if _, err := f.db.Exec("UPDATE hb_feishu_sent SET first_attempt=?", time.Now().Add(-2*time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if err := f.Accept(t.Context(), event(t, "recovery-inspect", "/recover")); err != nil {
		t.Fatal(err)
	}
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = f.ReceiptOnce(t.Context())
	if !reply || cl.submissions != 0 {
		t.Fatal("recovery reply starved by expired prior send")
	}
}
func TestRecoveryDeliveryRetriesOriginalUUIDAndNeverProject(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := dialogueClient(t, c)
	var uuids []string
	fail := true
	f, err := Open(t.Context(), c, cl, func(_ context.Context, to, uuid string, _ bool, text string) error {
		uuids = append(uuids, uuid)
		if fail {
			return p.ErrUnavailable
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	in, err := f.Normalize(event(t, "original-task", "work"))
	if err != nil {
		t.Fatal(err)
	}
	cl.task = p.Task{ID: "original-task", Request: in.Request, State: p.Succeeded, Result: &p.Result{Output: json.RawMessage(`{"text":"original answer"}`)}}
	cl.deliveries = []p.Delivery{{ID: "original-delivery", TaskID: cl.task.ID, Origin: in.Request.Origin, State: p.Succeeded, Result: cl.task.Result}}
	for _, expected := range []bool{false, true} {
		fail = !expected
		ctx := context.WithValue(t.Context(), dialogueReceiptKey{}, &dialogueReceipt{})
		if err := f.recoverDelivery(ctx, p.ID(), in, []string{cl.task.ID}); err != nil {
			t.Fatal(err)
		}
	}
	if len(uuids) != 2 || uuids[0] != uuids[1] || cl.ack != 1 || cl.submissions != 0 {
		t.Fatal("delivery recovery changed UUID or replayed work")
	}
	foreign := in
	foreign.Request.Origin.Actor = "foreign"
	r := &dialogueReceipt{}
	if err := f.recoverDelivery(context.WithValue(t.Context(), dialogueReceiptKey{}, r), "foreign", foreign, []string{cl.task.ID}); err != nil || !r.Rejected {
		t.Fatal("foreign agent recovered delivery", err)
	}
}
