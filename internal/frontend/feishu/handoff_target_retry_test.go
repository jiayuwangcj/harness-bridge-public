package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestAcceptedHandoffDoesNotResolveTargetAgain(t *testing.T) {
	c, client := handoffFixture(t)
	f := openHandoffFrontend(t, c, client)
	defer f.Close()
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "target", Argument: "next"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "switch-once", "switch target")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var id, parent string
	if err := f.db.QueryRow("SELECT id,json_extract(data,'$.parent') FROM hb_feishu_handoffs").Scan(&id, &parent); err != nil {
		t.Fatal(err)
	}
	client.contextHook = func(action string) error {
		if action == "context_info" {
			return p.ErrUnsupported
		}
		return nil
	}
	if err := f.HandoffOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if handoffState(t, f) != "blocked" {
		t.Fatal("missing pause")
	}
	var lookups int
	client.contextHook = func(action string) error {
		if action == "workspaces" {
			lookups++
			return p.ErrUnavailable
		}
		return nil
	}
	for range 3 {
		if err := f.DialogueOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var done bool
	var state string
	if err := f.db.QueryRow("SELECT done FROM hb_feishu_ingress WHERE id=?", parent).Scan(&done); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRow("SELECT state FROM hb_feishu_dialogue WHERE id=?", parent).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if done || state != "waiting_handoff" || plans != 1 || lookups != 0 {
		t.Fatal("paused switch became rejected or resolved twice", done, state, plans, lookups)
	}
	h, _, err := f.loadHandoff(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	modified := h.Source
	modified.Text = "/target other"
	if err = f.selectTarget(t.Context(), id, modified, []string{"other"}); !errors.Is(err, p.ErrConflict) {
		t.Fatal("same operation changed destination", err)
	}
	client.contextHook = nil
	if err = f.saveHandoff(t.Context(), h, h.Phase); err != nil {
		t.Fatal(err)
	}
	pumpHandoff(t, f)
	if handoffState(t, f) != "applied" {
		t.Fatal("original switch not recovered")
	}
	if err = f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if plans != 1 || client.submissions != 0 {
		t.Fatal("recovery replayed planning or execution")
	}
	var data string
	if err = f.db.QueryRow("SELECT data FROM hb_feishu_handoffs WHERE id=?", id).Scan(&data); err != nil || !json.Valid([]byte(data)) {
		t.Fatal("invalid durable handoff", err)
	}
}
