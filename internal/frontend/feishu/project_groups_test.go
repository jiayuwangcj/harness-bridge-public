package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

func projectConfig(t *testing.T) Config {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.ProjectGroups = true
	c.Routes[0].Origin.Kind = "p2p"
	c.Routes[0].Origin.Chat = "paired-private"
	c.Routes[0].Origin.Thread = ""
	c.Routes[0].Workspaces = []string{"second-project"}
	return c
}
func projectEvent(t *testing.T, id, chat, thread, text string) *im.P2MessageReceiveV1 {
	e := event(t, id, text)
	e.Event.Message.ChatId = &chat
	e.Event.Message.ThreadId = &thread
	e.Event.Message.ParentId = nil
	e.Event.Message.Mentions = []*im.MentionEvent{{Id: &im.UserId{OpenId: new("bot-synthetic")}}}
	return e
}
func projectClient(c Config) *managedClient {
	cl := &managedClient{}
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		var raw []byte
		switch op.Action {
		case "workspaces":
			raw, _ = json.Marshal(workspaceInfo{Workspace: op.Workspace, Path: filepath.Join(c.StateDir, op.Workspace), Resource: "host-" + op.Workspace})
		case "session_busy":
			raw = []byte(`{"busy":false}`)
		case "status":
			raw = []byte(`{"phase":"idle","next_model":{"model":"synthetic"}}`)
		default:
			return p.AgentResponse{}, p.ErrUnsupported
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	return cl
}
func openProject(t *testing.T, c Config, cl Client) *Frontend {
	t.Helper()
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	f.conversationRegistrar = func(context.Context, p.Origin) error { return nil }
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func TestProjectGroupsAdmitOnlyPairedActorAndNeverInheritPrivateWorkspace(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	registrations := map[p.Origin]bool{}
	lost := true
	f.conversationRegistrar = func(_ context.Context, o p.Origin) error {
		registrations[o] = true
		if lost {
			lost = false
			return p.ErrUnavailable
		}
		return nil
	}
	e := projectEvent(t, "first-group-message", "group-a", "", "/help")
	if err := f.Accept(t.Context(), e); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("lost admission not retained")
	}
	if _, err := f.Normalize(e); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("failed registration authorized local group")
	}
	if err := f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	if in.Request.WorkspacePath != "" || in.Request.Session == c.Routes[0].Session || len(registrations) != 1 {
		t.Fatal("new group inherited private worktree/history")
	}
	if err := f.ControlOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	plain := projectEvent(t, "plain-unbound", "group-a", "", "write files")
	if err := f.Accept(t.Context(), plain); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 0 {
		t.Fatal("unbound group dispatched model", err)
	}
	for _, mutate := range []func(*im.P2MessageReceiveV1){
		func(v *im.P2MessageReceiveV1) { v.Event.Sender.SenderId.OpenId = new("stranger") },
		func(v *im.P2MessageReceiveV1) { v.EventV2Base.Header.AppID = "other-app" },
		func(v *im.P2MessageReceiveV1) { v.EventV2Base.Header.TenantKey = "other-tenant" },
		func(v *im.P2MessageReceiveV1) { v.Event.Sender.SenderType = new("bot") },
	} {
		candidate := projectEvent(t, "foreign-event", "new-group", "", "/help")
		mutate(candidate)
		if err := f.Accept(t.Context(), candidate); err != nil {
			t.Fatal(err)
		}
	}
	if len(registrations) != 1 {
		t.Fatal("foreign origin enrolled")
	}
	plainOwner := projectEvent(t, "owner-without-mention", "new-group", "", "读取本群普通消息")
	plainOwner.Event.Message.Mentions = nil
	if err := f.Accept(t.Context(), plainOwner); err != nil || len(registrations) != 2 {
		t.Fatal("owner needs an @ to admit project group", err)
	}
}

func TestGroupWorkspaceIsSharedByThreadsAndIsolatedAcrossGroupsAfterRestart(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	for i, chat := range []string{"group-a", "group-b"} {
		e := projectEvent(t, "bind-"+chat, chat, "", "/workspace")
		if err := f.admitProjectGroup(t.Context(), e); err != nil {
			t.Fatal(err)
		}
		in, err := f.Normalize(e)
		if err != nil {
			t.Fatal(err)
		}
		workspace := c.Routes[0].Workspace
		if i == 1 {
			workspace = "second-project"
		}
		if err := f.selectWorkspace(t.Context(), "bind-"+chat, in, workspace); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = openProject(t, c, cl)
	var sessions []string
	for _, chat := range []string{"group-a", "group-b"} {
		for _, thread := range []string{"", "thread-one", "thread-two"} {
			e := projectEvent(t, "query-"+chat+thread, chat, thread, "/workspace")
			in, err := f.Normalize(e)
			if err != nil {
				t.Fatal(err)
			}
			workspace := c.Routes[0].Workspace
			if chat == "group-b" {
				workspace = "second-project"
			}
			if in.Request.Workspace != workspace || in.Request.WorkspacePath != filepath.Join(c.StateDir, workspace) {
				t.Fatal("thread/group bound wrong directory")
			}
			base := p.ConversationSession(c.Routes[0].Session, groupRoot(in.Request.Origin))
			if thread != "" {
				base = p.Key(base, thread)
			}
			if workspace != c.Routes[0].Workspace {
				base = p.WorkspaceSession(base, workspace)
			}
			if in.Request.Session != base {
				t.Fatal("topic session no longer matches exact grant")
			}
			sessions = append(sessions, base)
			if thread != "" {
				before := in.Request.WorkspacePath
				if err := f.selectWorkspace(t.Context(), "topic-cannot-rebind-"+chat+thread, in, c.Routes[0].Workspace); err != nil {
					t.Fatal(err)
				}
				if f.route(in.Request.Origin).Binding.Path != before {
					t.Fatal("thread changed group project")
				}
			}
		}
	}
	seen := map[string]bool{}
	for _, s := range sessions {
		if seen[s] {
			t.Fatal("group/thread histories merged")
		}
		seen[s] = true
	}
	// Disabling the feature revokes dynamic groups without erasing the saved
	// private conversation or giving a group access to its history.
	f.config.ProjectGroups = false
	if _, err := f.Normalize(projectEvent(t, "revoked", "group-a", "", "/help")); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("disabled group accepted")
	}
}

func TestGroupDirectoryCannotChangeAroundActiveTaskInOtherThread(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	e := projectEvent(t, "bind", "group-a", "", "/workspace")
	if err := f.admitProjectGroup(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.selectWorkspace(t.Context(), "initial-binding", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	topic := projectEvent(t, "task-message", "group-a", "other-thread", "long task")
	if err := f.Accept(t.Context(), topic); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 1 {
		t.Fatal("task was not submitted", err)
	}
	in, err = f.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []p.State{p.Running, p.Queued, p.Unknown} {
		cl.task.State = state
		if err := f.selectWorkspace(t.Context(), "blocked-"+string(state), in, "second-project"); err != nil {
			t.Fatal(err)
		}
		if f.route(in.Request.Origin).Binding.Workspace != c.Routes[0].Workspace {
			t.Fatal("active/unknown thread lost engineering directory")
		}
	}
	cl.task.State = p.Succeeded
	if err := f.selectWorkspace(t.Context(), "after-completion", in, "second-project"); err != nil {
		t.Fatal(err)
	}
	if f.route(in.Request.Origin).Binding.Workspace != "second-project" {
		t.Fatal("completed group could not switch")
	}
}

func TestProjectGroupDefaultNodeFollowsBotChoiceWithoutPrivateDirectory(t *testing.T) {
	c := projectConfig(t)
	other := p.Target{Node: "second-node", Provider: "second-agent", Capability: "turn-synthetic"}
	c.Routes[0].Targets = []p.ExecutionChoice{{ID: "worker-example", Target: other}}
	c.Routes[0].DefaultTarget = "worker-example"
	f := openProject(t, c, projectClient(c))
	e := projectEvent(t, "first", "new-project-group", "", "/agent")
	if err := f.admitProjectGroup(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(e)
	if err != nil {
		t.Fatal(err)
	}
	choices := f.configuredAgentChoices(in.Request.Origin)
	if in.Request.Target != other || in.Request.WorkspacePath != "" || len(choices) != 1 || choices[0].ID != "worker-example" {
		t.Fatal("new group inherited wrong bot node or directory")
	}
	root := groupRoot(in.Request.Origin)
	if in.Request.Session != p.ChoiceSession(p.ConversationSession(c.Routes[0].Session, root), other) {
		t.Fatal("group choice session mismatches grant")
	}
	// No false name/prefix equivalence for another worker before an actual
	// workspace proves a shared physical worktree.
	if strings.Contains(in.Request.Session, c.Routes[0].Session) {
		t.Fatal("private session exposed")
	}
}

func TestBotNodePreferenceIsDurableAndIndependentOfPrivateProject(t *testing.T) {
	c := projectConfig(t)
	other := p.Target{Node: "second-node", Provider: "second-agent", Capability: "turn-synthetic"}
	c.Routes[0].Targets = []p.ExecutionChoice{{ID: "worker-example", Target: other}}
	f := openProject(t, c, projectClient(c))
	private := c.Routes[0]
	in := Inbound{Request: p.Request{Version: p.Version, Origin: private.Origin, Target: private.Target, Workspace: private.Workspace, WorkspacePath: private.Binding.Path, Session: private.Session}, Message: "node-setting", Text: "/node worker-example"}
	before := f.route(private.Origin)
	if err := f.selectProjectNode(t.Context(), "stable-node-change", in, []string{"worker-example"}); err != nil {
		t.Fatal(err)
	}
	after := f.route(private.Origin)
	if after.Target != before.Target || after.Session != before.Session || *after.Binding != *before.Binding {
		t.Fatal("node preference moved private project")
	}
	_ = f.Close()
	f = openProject(t, c, projectClient(c))
	e := projectEvent(t, "new-group-after-restart", "new-group", "", "/help")
	if err := f.admitProjectGroup(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	group, err := f.Normalize(e)
	if err != nil || group.Request.Target != other || group.Request.WorkspacePath != "" {
		t.Fatal("node preference not applied to new group", err)
	}
	if err := f.selectProjectNode(t.Context(), "future-default", in, []string{"default"}); err != nil {
		t.Fatal(err)
	}
	if route := f.route(group.Request.Origin); route.Target != other || route.Binding != nil {
		t.Fatal("preference rebound existing group")
	}
}
