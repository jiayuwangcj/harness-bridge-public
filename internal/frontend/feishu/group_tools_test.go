package feishu

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type groupCreator struct {
	*fakeGroupFields
	creates int
}

func (g *groupCreator) CreateConversation(_ context.Context, o p.Origin, id, name string) (p.Origin, error) {
	g.creates++
	o.Kind, o.Chat, o.Thread = "group", "created-project-group", ""
	return o, nil
}

func TestUnboundNaturalGroupRequestNeedsNoPrefixAndNoEngineeringTask(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	remote := &groupCreator{fakeGroupFields: &fakeGroupFields{values: map[string]p.ConversationField{}}}
	f.groupFields = remote
	plans := 0
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		var metadata struct {
			Prefix  string `json:"management_input_prefix"`
			Unbound bool   `json:"unbound_onboarding"`
		}
		_ = json.Unmarshal(in.Context, &metadata)
		if in.Text != "拉一个叫 HA 实验室的新群" || metadata.Prefix != "" || !metadata.Unbound {
			t.Fatal("prefix still required or input rewritten")
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "group", Argument: "create HA 实验室"}}}, nil
	})
	e := projectEvent(t, "natural-create", "group-before-binding", "", "拉一个叫 HA 实验室的新群")
	for range 2 {
		if err := f.Accept(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.GroupSetupsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.GroupInputsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 0 || remote.creates != 1 || plans != 1 {
		t.Fatal("created with engineering task or duplicate", err)
	}
	o := c.Routes[0].Origin
	o.Kind, o.Chat = "group", "created-project-group"
	if r := f.route(o); r == nil || r.Binding != nil || r.Session == c.Routes[0].Session {
		t.Fatal("new group missing or inherited worktree")
	}
	var text string
	if err := f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE text LIKE '%群已创建%' LIMIT 1").Scan(&text); err != nil {
		t.Fatal(err)
	}
}

func TestBoundNaturalGroupRequestStaysOnEngineeringAgent(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "bind-group", "bound-group", "/workspace")
	if err := f.selectWorkspace(t.Context(), "bind", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{}, nil
	})
	e := projectEvent(t, "rename-engineering", "bound-group", "", "把这个群改名为 HA 实验室")
	if err := f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	var kind, raw string
	if err := f.db.QueryRow("SELECT kind,data FROM hb_feishu_ingress WHERE data LIKE '%rename-engineering%' LIMIT 1").Scan(&kind, &raw); err != nil {
		t.Fatal(err)
	}
	if kind != "submit" || !strings.Contains(raw, "把这个群改名为 HA 实验室") {
		t.Fatal("ordinary input rerouted")
	}
	if err := f.DialogueOnce(t.Context()); err != nil || plans != 0 {
		t.Fatal("per-message management classification")
	}
}
