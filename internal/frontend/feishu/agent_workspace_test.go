package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestAgentSwitchRejectsOtherWorkspaceInstancesAcrossAllEntrypoints(t *testing.T) {
	for _, handoff := range []bool{false, true} {
		for _, command := range []string{"/agent", "/harness", "/target", "natural"} {
			for _, mismatch := range []string{"resource", "path", "missing_resource", "unavailable"} {
				t.Run(fmt.Sprintf("%v/%s/%s", handoff, command, mismatch), func(t *testing.T) {
					c, cl := handoffFixture(t)
					c.AgentHandoff = handoff
					switch mismatch {
					case "resource":
						cl.destResource = "different-host-copy"
					case "path":
						cl.destPath = "/another/project"
					case "missing_resource":
						cl.destResource = ""
					case "unavailable":
						cl.contextHook = func(action string) error {
							if action == "workspaces" {
								return p.ErrUnavailable
							}
							return nil
						}
					}
					f := openHandoffFrontend(t, c, cl)
					defer f.Close()
					in, err := f.Normalize(event(t, "list", "/agent"))
					if err != nil {
						t.Fatal(err)
					}
					for _, choice := range f.availableAgentChoices(t.Context(), "catalog", in) {
						if choice.ID == "next" {
							t.Fatal("incompatible workspace advertised")
						}
					}
					if command == "natural" {
						f.planner = testPlanner(func(_ context.Context, input port.DialogueInput) (port.DialoguePlan, error) {
							var context struct {
								Targets []p.ExecutionChoice `json:"authorized_targets"`
							}
							if json.Unmarshal(input.Context, &context) != nil {
								t.Fatal("invalid context")
							}
							for _, choice := range context.Targets {
								if choice.ID == "next" {
									t.Fatal("management model offered other workspace")
								}
							}
							// A stale or invented model choice must also fail at execution.
							return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "target", Argument: "next"}}, Dispatch: true}, nil
						})
						err = f.Accept(t.Context(), managementEvent(t, "switch", "切换到 next 并继续"))
						if err == nil {
							err = f.DialogueOnce(t.Context())
						}
					} else {
						err = f.Accept(t.Context(), event(t, "switch", command+" next"))
						if err == nil {
							err = f.ControlOnce(t.Context())
						}
					}
					if err != nil {
						t.Fatal(err)
					}
					if err = f.SubmitOnce(t.Context()); err != nil {
						t.Fatal(err)
					}
					var handoffs, changes int
					if err = f.db.QueryRow("SELECT count(*) FROM hb_feishu_handoffs").Scan(&handoffs); err != nil {
						t.Fatal(err)
					}
					if err = f.db.QueryRow("SELECT count(*) FROM hb_feishu_target_changes").Scan(&changes); err != nil {
						t.Fatal(err)
					}
					route := f.route(c.Routes[0].Origin)
					if handoffs != 0 || changes != 0 || route.Target != cl.source || route.Binding.Path != cl.sourcePath || cl.exports != 0 || cl.imports != 0 || cl.controls != 0 || cl.submissions != 0 {
						t.Fatal("rejected switch changed project, held input or performed native work")
					}
				})
			}
		}
	}
}

func TestSameWorkspaceAgentSwitchPreservesProjectInsteadOfOldTargetBinding(t *testing.T) {
	for _, handoff := range []bool{false, true} {
		t.Run(fmt.Sprint(handoff), func(t *testing.T) {
			c, cl := handoffFixture(t)
			c.AgentHandoff = handoff
			c.Routes[0].Targets[0].Workspaces = []string{"other-project"}
			c.Routes[0].Targets[0].Binding = &p.WorkspaceBinding{Workspace: "other-project", Path: "/previous/project"}
			f := openHandoffFrontend(t, c, cl)
			in, err := f.Normalize(event(t, "list", "/agent"))
			if err != nil {
				t.Fatal(err)
			}
			choices := f.availableAgentChoices(t.Context(), "catalog", in)
			if len(choices) != 2 {
				t.Fatal("same-host workers not offered")
			}
			if err = f.Accept(t.Context(), event(t, "switch", "/agent next")); err != nil {
				t.Fatal(err)
			}
			if err = f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if handoff {
				pumpHandoff(t, f)
			}
			if err = f.Close(); err != nil {
				t.Fatal(err)
			}
			f = openHandoffFrontend(t, c, cl)
			defer f.Close()
			route := f.route(c.Routes[0].Origin)
			if route.Target != c.Routes[0].Targets[0].Target || route.Workspace != in.Request.Workspace || route.Binding == nil || route.Binding.Path != in.Request.WorkspacePath {
				t.Fatal("switch or restart adopted another project")
			}
			if !handoff && (cl.exports != 0 || cl.imports != 0) {
				t.Fatal("disabled handoff exported history")
			}
		})
	}
}

func TestHandoffRecoveryRechecksWorkspaceBeforeEffectsOrCommit(t *testing.T) {
	for _, phase := range []string{"prepare", "quiesce", "export", "import", "commit"} {
		t.Run(phase, func(t *testing.T) {
			c, cl := handoffFixture(t)
			f := openHandoffFrontend(t, c, cl)
			if err := f.Accept(t.Context(), event(t, "switch", "/agent next")); err != nil {
				t.Fatal(err)
			}
			if err := f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			var id string
			if err := f.db.QueryRow("SELECT id FROM hb_feishu_handoffs").Scan(&id); err != nil {
				t.Fatal(err)
			}
			h, _, err := f.loadHandoff(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			if err = f.saveHandoff(t.Context(), h, phase); err != nil {
				t.Fatal(err)
			}
			f.Close()
			cl.destResource = "different-host-copy"
			f = openHandoffFrontend(t, c, cl)
			defer f.Close()
			pumpHandoff(t, f)
			if handoffState(t, f) != "blocked" {
				t.Fatal("old plan accepted after workspace changed")
			}
			if err = f.Accept(t.Context(), event(t, "recover", "/handoff recover")); err != nil {
				t.Fatal(err)
			}
			if err = f.ControlOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			pumpHandoff(t, f)
			if cl.exports != 0 || cl.imports != 0 || cl.controls != 0 || cl.submissions != 0 || f.route(c.Routes[0].Origin).Target != cl.source {
				t.Fatal("fresh recovery bypassed workspace policy or replayed effects")
			}
			var detail string
			if err = f.db.QueryRow("SELECT error FROM hb_feishu_handoffs WHERE id=?", id).Scan(&detail); err != nil || !strings.Contains(detail, "不提供跨节点") {
				t.Fatal("missing actionable restriction", err)
			}
		})
	}
}
