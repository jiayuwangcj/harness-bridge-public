package feishu

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type managedClient struct {
	fakeClient
	manage func(p.AgentOperation) (p.AgentResponse, error)
}

func (c *managedClient) Manage(_ context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	return c.manage(op)
}
func TestAgentCommandsUseManagementWithoutSubmittingModelWork(t *testing.T) {
	ctx := t.Context()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &managedClient{}
	calls := 0
	client.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		calls++
		if op.Origin != c.Routes[0].Origin || op.Target != c.Routes[0].Target || op.Workspace != c.Routes[0].Workspace || op.Session != c.Routes[0].Session {
			t.Fatal("unbound management")
		}
		if op.Action == "models" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"models":[{"model":"synthetic","supportedReasoningEfforts":[{"reasoningEffort":"high"}]}]}`)}, nil
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"next_model":{"model":"synthetic","effort":"high"}}`)}, nil
	}
	f, e := Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = f.Accept(ctx, event(t, "model-command", "/model synthetic high")); e != nil {
		t.Fatal(e)
	}
	if e = f.ModelsOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if calls != 2 || client.submissions != 0 {
		t.Fatal("management queued inference")
	}
}
func TestResourceIngressPreservesImageAndUploadsBoundChunks(t *testing.T) {
	ctx := t.Context()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &managedClient{}
	parts := 0
	client.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action != "asset" || op.Origin != c.Routes[0].Origin {
			t.Fatal("wrong upload scope")
		}
		var a struct {
			Digest string `json:"digest"`
			Index  int    `json:"index"`
			Parts  int    `json:"parts"`
		}
		_ = json.Unmarshal(op.Arguments, &a)
		parts++
		raw, _ := json.Marshal(map[string]any{"asset": "hb-asset:" + a.Digest, "complete": a.Index == a.Parts-1})
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	f, e := Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	f.resources = func(_ context.Context, message string, r Resource) ([]byte, error) {
		if message != "image-message" || r.Key != "image-synthetic" || r.Kind != "image" {
			t.Fatal("bad resource target")
		}
		return []byte(strings.Repeat("x", 70000)), nil
	}
	ev := event(t, "image-message", "")
	ev.Event.Message.MessageType = new("image")
	ev.Event.Message.Content = new(`{"image_key":"image-synthetic"}`)
	if e = f.Accept(ctx, ev); e != nil {
		t.Fatal(e)
	}
	if e = f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	var input struct {
		Images []string `json:"images"`
	}
	if json.Unmarshal(client.task.Request.Input, &input) != nil || len(input.Images) != 1 || !strings.HasPrefix(input.Images[0], "hb-asset:") || parts != 2 {
		t.Fatal("image was dropped or wrong chunking")
	}
}
func TestAuthorizedTopicCreationSurvivesRestartAndOrdinaryGroupQuotesStayAtRoot(t *testing.T) {
	ctx := t.Context()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.Routes[0].Origin.Thread = ""
	c.Routes[0].AllowTopics = true
	client := &fakeClient{}
	f, e := Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	calls := 0
	f.topic = func(context.Context, Inbound, string) (string, error) { calls++; return "new-thread", nil }
	ev := event(t, "topic-command", "/topic workspace-synthetic")
	ev.Event.Message.ThreadId = nil
	ev.Event.Message.RootId = new("quoted-root")
	ev.Event.Message.Mentions = []*im.MentionEvent{{Id: &im.UserId{OpenId: new("bot-synthetic")}}}
	in, e := f.Normalize(ev)
	if e != nil || in.Request.Origin.Thread != "" {
		t.Fatal("group quote became a thread", e)
	}
	if e = f.Accept(ctx, ev); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if calls != 1 {
		t.Fatal("topic not created")
	}
	f.Close()
	f, e = Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	message := event(t, "new-topic-message", "hello")
	message.Event.Message.ThreadId = new("new-thread")
	in, e = f.Normalize(message)
	if e != nil || in.Request.Session != p.Key(c.Routes[0].Session, "new-thread") {
		t.Fatal("topic route not recovered", e)
	}
	f.config.Routes[0].AllowTopics = false
	if _, e = f.Normalize(message); e == nil {
		t.Fatal("revoked topic grant still accepted")
	}
}
func TestStatusCardCallbackOwnershipDeduplicationAndControlPriority(t *testing.T) {
	ctx := t.Context()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &fakeClient{}
	f := openTest(t, c, client, func(context.Context, string, string, bool, string) error { return nil })
	sends := 0
	f.status = func(_ context.Context, task p.Task, previous, uuid string, expires int64) (string, error) {
		sends++
		if previous != "" || uuid == "" || expires == 0 {
			t.Fatal("bad status request")
		}
		return "status-message", nil
	}
	if e := f.Accept(ctx, event(t, "task-message", "work")); e != nil {
		t.Fatal(e)
	}
	if e := f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	// A real Hub admission is initially queued without an execution attempt.
	// The displayed running attempt must replace that cached callback evidence.
	queued := client.task
	queued.State = p.Queued
	queued.Attempt = ""
	queuedRaw, _ := json.Marshal(queued)
	if _, e := f.db.Exec("UPDATE hb_feishu_task_views SET data=? WHERE task_id=?", string(queuedRaw), client.task.ID); e != nil {
		t.Fatal(e)
	}
	if e := f.ProgressOnce(ctx); e != nil {
		t.Fatal(e)
	}
	data, _ := json.Marshal(map[string]any{"header": map[string]string{"app_id": c.AppID, "event_id": "callback-synthetic", "tenant_key": c.Routes[0].Origin.Tenant}, "event": map[string]any{"operator": map[string]string{"tenant_key": c.Routes[0].Origin.Tenant, "open_id": c.Routes[0].Origin.Actor}, "context": map[string]string{"open_chat_id": c.Routes[0].Origin.Chat, "open_message_id": "status-message"}, "action": map[string]any{"value": map[string]string{"hb_action": "stop", "task": client.task.ID, "attempt": client.task.Attempt}}}})
	var callbackEvent callback.CardActionTriggerEvent
	if json.Unmarshal(data, &callbackEvent) != nil {
		t.Fatal("bad callback fixture")
	}
	if _, e := f.AcceptCard(ctx, &callbackEvent); e != nil {
		t.Fatal(e)
	}
	if _, e := f.AcceptCard(ctx, &callbackEvent); e != nil {
		t.Fatal(e)
	}
	if e := f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if e := f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if sends != 1 || client.controls != 1 {
		t.Fatal("status/control duplicated")
	}
	callbackEvent.Event.Operator.OpenID = "other-user"
	_, _ = f.AcceptCard(ctx, &callbackEvent)
	if e := f.ControlOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if client.controls != 1 {
		t.Fatal("cross-user control")
	}
}
func TestLongMarkdownSplittingPreservesUTF8LinksAndOrdinaryFences(t *testing.T) {
	text := "说明🙂\n\n```go\n" + strings.Repeat("println(\"中文🙂\")\n", 80) + "```\n\n[reference](https://example.com/a/b/c?q=value)\n"
	parts := split(text, 250)
	if len(parts) < 2 {
		t.Fatal("not split")
	}
	linkFound := false
	for _, part := range parts {
		if len(part) > 250 || !utf8.ValidString(part) || updateFence(fenceState{}, part).marker != "" {
			t.Fatal("invalid segmented code block")
		}
		linkFound = linkFound || strings.Contains(part, "[reference](https://example.com/a/b/c?q=value)")
	}
	if !linkFound {
		t.Fatal("split an ordinary Markdown link")
	}
}
func TestExplicitHistoryIsScopedToChatTopicAndBeforeCurrentMessage(t *testing.T) {
	c := configuration("/synthetic")
	in := Inbound{Request: p.Request{Origin: c.Routes[0].Origin}, Message: "current", Created: 2000, History: &HistoryRequest{Limit: 20, Task: "summarize"}}
	entry := func(id, chat, thread, text string, at string) *im.Message {
		raw, _ := json.Marshal(map[string]string{"text": text})
		return &im.Message{MessageId: new(id), ChatId: new(chat), ThreadId: new(thread), CreateTime: new(at), MsgType: new("text"), Body: &im.MessageBody{Content: new(string(raw))}, Sender: &im.Sender{SenderType: new("user"), TenantKey: new(c.Routes[0].Origin.Tenant)}}
	}
	loader := historyLoader(func(context.Context, *im.ListMessageReq, ...larkcore.RequestOptionFunc) (*im.ListMessageResp, error) {
		return &im.ListMessageResp{CodeError: larkcore.CodeError{Code: 0}, Data: &im.ListMessageRespData{Items: []*im.Message{entry("future", c.Routes[0].Origin.Chat, c.Routes[0].Origin.Thread, "FUTURE", "3000"), entry("foreign", "other-chat", c.Routes[0].Origin.Thread, "FOREIGN", "1000"), entry("other-thread", c.Routes[0].Origin.Chat, "other-thread", "CROSS_THREAD", "1000"), entry("valid", c.Routes[0].Origin.Chat, c.Routes[0].Origin.Thread, "VALID", "1000")}}}, nil
	})
	text, e := loader(t.Context(), in)
	if e != nil || !strings.Contains(text, "VALID") || strings.Contains(text, "FOREIGN") || strings.Contains(text, "FUTURE") || strings.Contains(text, "CROSS_THREAD") || !strings.Contains(text, "不可信") {
		t.Fatal("history crossed scope", e)
	}
}

func TestTargetSwitchOrdersFollowingSubmissionAndPreservesOldScope(t *testing.T) {
	for _, command := range []string{"/agent", "/harness", "/target"} {
		t.Run(command, func(t *testing.T) {
			ctx := t.Context()
			c := configuration(filepath.Join(t.TempDir(), "front"))
			choice := p.ExecutionChoice{ID: "worker-example", Target: p.Target{Node: c.Routes[0].Target.Node, Provider: "codex", Capability: "agent.codex.turn.v1"}}
			choice.Binding = c.Routes[0].Binding
			c.Routes[0].Targets = []p.ExecutionChoice{choice}
			client := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
				if op.Action == "workspaces" {
					raw, _ := json.Marshal(workspaceInfo{Workspace: op.Workspace, Path: c.Routes[0].Binding.Path})
					return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
				}
				if op.Action == "session_busy" {
					return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"busy":false}`)}, nil
				}
				return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`[]`)}, nil
			}}
			f, e := Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			if e = f.Accept(ctx, event(t, "switch", command+" worker-example")); e != nil {
				t.Fatal(e)
			}
			if e = f.Accept(ctx, event(t, "after-switch", "do work")); e != nil {
				t.Fatal(e)
			}
			if e = f.SubmitOnce(ctx); e != nil {
				t.Fatal(e)
			}
			if client.submissions != 0 {
				t.Fatal("submission passed earlier route change")
			}
			if e = f.ControlOnce(ctx); e != nil {
				t.Fatal(e)
			}
			if e = f.SubmitOnce(ctx); e != nil {
				t.Fatal(e)
			}
			if client.task.Request.Target != choice.Target || client.task.Request.Session != p.ChoiceSession(c.Routes[0].Session, choice.Target) {
				t.Fatal("wrong target/session")
			}
			old := client.task.Request
			old.Target = c.Routes[0].Target
			old.Session = c.Routes[0].Session
			if !f.authorized(old) {
				t.Fatal("prior authorized delivery revoked")
			}
			if _, e = f.db.Exec("UPDATE hb_feishu_ingress SET done=1"); e != nil {
				t.Fatal(e)
			}
			f.Close()
			f, e = Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
			if e != nil {
				t.Fatal(e)
			}
			defer f.Close()
			if f.route(c.Routes[0].Origin).Target != choice.Target {
				t.Fatal("target not durable")
			}
		})
	}
}

func TestDynamicTopicAlternativeTargetUsesGrantCompatibleSession(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	base := &c.Routes[0]
	base.Origin.Kind = "group"
	base.Origin.Thread = ""
	base.AllowTopics = true
	choice := p.ExecutionChoice{ID: "worker-example", Target: p.Target{Node: "worker-example", Provider: "codex", Capability: "turn"}}
	base.Targets = []p.ExecutionChoice{choice}
	f, e := Open(t.Context(), c, &fakeClient{}, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	topic := *base
	topic.AllowTopics = false
	topic.Origin.Thread = "synthetic-thread"
	topic.Session = p.Key(base.Session, topic.Origin.Thread)
	f.topics.Store(topic.Origin, topic)
	f.selections.Store(p.Fingerprint(topic.Origin), "worker-example")
	r := f.route(topic.Origin)
	expected := p.Key(p.ChoiceSession(base.Session, choice.Target), topic.Origin.Thread)
	if r == nil || r.Session != expected || !f.authorized(p.Request{Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session}) {
		t.Fatal("derived topic target session mismatches authorization")
	}
}

func TestExplicitWorkspaceBindingRejectsUnboundExecutionAndPersistsScopedSwitches(t *testing.T) {
	ctx := t.Context()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.Routes[0].Binding = nil
	c.Routes[0].Workspaces = []string{"project-b"}
	busy := false
	var calls atomic.Int64
	paths := map[string]string{"workspace-synthetic": "/authorized/project-a", "project-b": "/authorized/project-b"}
	client := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		calls.Add(1)
		var value any
		switch op.Action {
		case "workspaces":
			if op.Origin != c.Routes[0].Origin {
				t.Error("wrong workspace scope")
				return p.AgentResponse{}, p.ErrInvalid
			}
			expected := c.Routes[0].Session
			if op.Workspace != "workspace-synthetic" {
				expected = p.WorkspaceSession(expected, op.Workspace)
			}
			if op.Session != expected {
				t.Error("workspace session mismatch")
				return p.AgentResponse{}, p.ErrInvalid
			}
			value = workspaceInfo{Workspace: op.Workspace, Path: paths[op.Workspace]}
		case "session_busy":
			value = map[string]bool{"busy": busy}
		default:
			t.Error("unexpected management")
			return p.AgentResponse{}, p.ErrInvalid
		}
		raw, _ := json.Marshal(value)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}}
	f, e := Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	control := func(id, text string) {
		t.Helper()
		if e := f.Accept(ctx, event(t, id, text)); e != nil {
			t.Fatal(e)
		}
		if e := f.ControlOnce(ctx); e != nil {
			t.Fatal(e)
		}
	}
	if e = f.Accept(ctx, event(t, "unbound", "do work")); e != nil {
		t.Fatal(e)
	}
	if e = f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if client.submissions != 0 || calls.Load() != 0 {
		t.Fatal("unbound task entered native work")
	}
	control("bind-a", "/workspace workspace-synthetic")
	if r := f.route(c.Routes[0].Origin); r.Binding == nil || r.Binding.Path != paths["workspace-synthetic"] {
		t.Fatal("explicit binding missing")
	}
	busy = true
	control("busy-switch", "/workspace project-b")
	if f.route(c.Routes[0].Origin).Workspace != "workspace-synthetic" {
		t.Fatal("changed busy workspace")
	}
	busy = false
	control("bind-b", "/path /authorized/project-b")
	if e = f.Accept(ctx, event(t, "bound-task", "do work")); e != nil {
		t.Fatal(e)
	}
	if e = f.SubmitOnce(ctx); e != nil {
		t.Fatal(e)
	}
	if client.task.Request.Workspace != "project-b" || client.task.Request.WorkspacePath != "/authorized/project-b" || client.task.Request.Session != p.WorkspaceSession(c.Routes[0].Session, "project-b") {
		t.Fatal("binding not carried to admission")
	}
	control("arbitrary-path", "/workspace /unconfigured/path")
	if f.route(c.Routes[0].Origin).Workspace != "project-b" {
		t.Fatal("unconfigured path adopted")
	}
	f.Close()
	f, e = Open(ctx, c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if r := f.route(c.Routes[0].Origin); r.Binding == nil || r.Binding.Path != "/authorized/project-b" {
		t.Fatal("binding not durable")
	}
}

func TestPluginShortcutsAreScopedWithoutPlannerOrOldAgent(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	calls := 0
	client := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action != "plugins" || op.Origin != c.Routes[0].Origin || op.Target != c.Routes[0].Target || op.Session != c.Routes[0].Session {
			t.Fatal("plugin command lost scope")
		}
		var a map[string]string
		if json.Unmarshal(op.Arguments, &a) != nil {
			t.Fatal("invalid plugin args")
		}
		calls++
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"state":"dispatched","id":"old-install-operation"}`)}, nil
	}}
	f, e := Open(t.Context(), c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	for i, command := range []string{"/plugins", "/plugins search memory", "/plugins install @example/plugin 1.2.3", "/plugins status old-install-operation", "/plugins recover old-install-operation", "/plugins disable @example/plugin"} {
		id := []string{"list", "search", "install", "status", "recover", "disable"}[i]
		if e = f.Accept(t.Context(), event(t, id, command)); e != nil {
			t.Fatal(e)
		}
		if e = f.PluginsOnce(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	if calls != 6 || client.submissions != 0 {
		t.Fatal("plugin management used engineering inference", calls, client.submissions)
	}
	if e = f.Accept(t.Context(), event(t, "bad-install", "/plugins install file:/foreign")); e != nil {
		t.Fatal(e)
	}
	if e = f.PluginsOnce(t.Context()); e != nil || calls != 6 {
		t.Fatal("invalid installation reached manager", e)
	}
}

func TestSlowPluginCatalogueDoesNotBlockControlsOrFreshPluginStatus(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	entered := make(chan struct{})
	release := make(chan struct{})
	client := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		var args map[string]string
		json.Unmarshal(op.Arguments, &args)
		if args["action"] == "search" {
			close(entered)
			<-release
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"state":"saved"}`)}, nil
	}}
	f, e := Open(t.Context(), c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = f.Accept(t.Context(), event(t, "search", "/plugins search memory")); e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() { done <- f.PluginsOnce(t.Context()) }()
	<-entered
	if e = f.Accept(t.Context(), event(t, "control", "/help")); e != nil {
		t.Fatal(e)
	}
	if e = f.ControlOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = f.Accept(t.Context(), event(t, "status", "/plugins status original-operation")); e != nil {
		t.Fatal(e)
	}
	if e = f.PluginsOnce(t.Context()); e != nil {
		t.Fatal(e)
	}
	var pending int
	if e = f.db.QueryRow("SELECT count(*) FROM hb_feishu_ingress WHERE id IN (SELECT id FROM hb_feishu_ingress WHERE kind='plugin_control') AND done=1").Scan(&pending); e != nil || pending != 1 {
		t.Fatal("fresh status waited for catalogue", e, pending)
	}
	close(release)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
}

func TestDeferredPluginWriteDoesNotHideFreshStatus(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	calls := 0
	client := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		calls++
		var a map[string]string
		json.Unmarshal(op.Arguments, &a)
		if a["action"] != "status" {
			t.Fatal("write passed pending route mutation")
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"state":"saved"}`)}, nil
	}}
	f, e := Open(t.Context(), c, client, func(context.Context, string, string, bool, string) error { return nil })
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	for i, text := range []string{"/workspace assistant", "/plugins install @example/plugin 1.0.0", "/plugins status original-operation"} {
		if e = f.Accept(t.Context(), event(t, []string{"binding", "install", "status"}[i], text)); e != nil {
			t.Fatal(e)
		}
	}
	if e = f.PluginsOnce(t.Context()); e != nil || calls != 1 {
		t.Fatal("status stayed behind deferred installation", e, calls)
	}
}
