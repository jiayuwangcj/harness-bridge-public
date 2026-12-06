package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestCompactQueuesScopedMaintenanceAcrossRestartAndLostReceipt(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.CardActions = true
	cl := &managedClient{}
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action != "compact_info" || op.Origin != c.Routes[0].Origin || op.Target != c.Routes[0].Target || op.Session != c.Routes[0].Session {
			t.Fatal("maintenance discovery changed origin or attempted model work")
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"supported":true,"available":true}`)}, nil
	}
	transport := func(context.Context, string, string, bool, string) error { return p.ErrUnavailable }
	f, err := Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	e := event(t, "compact-anchor", "/compact")
	if err = f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if err = f.ControlOnce(t.Context()); err != nil || cl.submissions != 0 {
		t.Fatal("control worker performed inference", err)
	}
	if err = f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("expected failed acknowledgement delivery", err)
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Redelivery of the same platform event must not queue another operation.
	_ = f.Accept(t.Context(), e)
	for range 2 {
		if err = f.ControlOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err = f.SubmitOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if cl.submissions != 1 || !compactInput(cl.task.Request.Input) || cl.task.Request.Origin != c.Routes[0].Origin || cl.task.Request.WorkspacePath != c.Routes[0].Binding.Path {
		t.Fatal("lost receipt/restart changed maintenance identity or created duplicates")
	}
}

func TestCompactUnsupportedOrMissingHistoryDoesNotSubmit(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		c := configuration(filepath.Join(t.TempDir(), "front"))
		cl := &managedClient{manage: func(p.AgentOperation) (p.AgentResponse, error) {
			if unavailable {
				return p.AgentResponse{}, p.ErrUnsupported
			}
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"supported":true,"available":false}`)}, nil
		}}
		f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		_ = f.Accept(t.Context(), event(t, "no-compact", "/compact"))
		if err := f.ControlOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 0 {
			t.Fatal("unsupported provider received compact as ordinary text", err)
		}
	}
}

func TestNaturalCompactPlanCannotAlsoDispatchEngineeringWork(t *testing.T) {
	call := port.DialogueCall{Name: "compact"}
	if err := validateDialogue(port.DialoguePlan{Calls: []port.DialogueCall{call}}); err != nil {
		t.Fatal(err)
	}
	for _, plan := range []port.DialoguePlan{
		{Calls: []port.DialogueCall{call}, Dispatch: true},
		{Calls: []port.DialogueCall{call, {Name: "reset"}}},
		{Calls: []port.DialogueCall{{Name: "compact", Argument: "rerun everything"}}},
	} {
		if !errors.Is(validateDialogue(plan), p.ErrInvalid) {
			t.Fatal("compact plan could also repeat an engineering request")
		}
	}
}
