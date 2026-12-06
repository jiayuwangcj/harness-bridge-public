package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestAgentCommandAliasesBypassPlannerAndShareAuthorization(t *testing.T) {
	for _, command := range []string{"/agent", "/harness", "/target"} {
		t.Run(command, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			c.Routes[0].Targets = []p.ExecutionChoice{{ID: "laptop", Target: p.Target{Node: c.Routes[0].Target.Node, Provider: "native", Capability: "agent.native.v1"}}}
			cl := dialogueClient(t, c)
			base := cl.manage
			cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
				if op.Action == "workspaces" {
					raw, _ := json.Marshal(workspaceInfo{Workspace: op.Workspace, Path: c.Routes[0].Binding.Path})
					return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
				}
				if op.Action == "session_busy" {
					return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":true}`)}, nil
				}
				return base(op)
			}
			f, err := OpenWithPlanner(t.Context(), c, cl, nil, testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
				t.Fatal("direct Agent command called management model")
				return port.DialoguePlan{}, nil
			}))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			for _, tc := range []struct{ id, suffix, want string }{
				{"list", "", "laptop"},
				{"unauthorized", " forbidden-agent", "未获授权"},
				{"busy", " laptop", "未结束或待核对"},
			} {
				ev := event(t, tc.id, command+tc.suffix)
				in, err := f.Normalize(ev)
				if err != nil || in.Command != "/target" || in.Management || !bindingCommand(command) {
					t.Fatal("alias escaped canonical control and route ordering", err)
				}
				if err = f.Accept(t.Context(), ev); err != nil {
					t.Fatal(err)
				}
				if err = f.DialogueOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err = f.ControlOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
				var text string
				if err = f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE message=?", tc.id).Scan(&text); err != nil || !strings.Contains(text, tc.want) {
					t.Fatal("missing actual list or rejection", err)
				}
			}
			if cl.submissions != 0 || f.route(c.Routes[0].Origin).Target != c.Routes[0].Target {
				t.Fatal("listing or rejected alias changed target or submitted work")
			}
		})
	}
}
