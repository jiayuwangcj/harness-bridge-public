package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkevent "github.com/larksuite/oapi-sdk-go/v3/event"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type setupFields struct {
	*fakeGroupFields
	access    p.ConversationAccess
	accessErr error
}

func (g *setupFields) ReadConversationAccess(context.Context, p.Origin) (p.ConversationAccess, error) {
	return g.access, g.accessErr
}

func TestCreatedGroupAutomaticallyBindsNamedWorkspaceBeforeAnyMessageAndAfterRestart(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	remote := &groupCreator{fakeGroupFields: &fakeGroupFields{values: map[string]p.ConversationField{}}}
	f.groupFields = remote
	v, err := f.nativeGroups().Create(t.Context(), p.Key("create-autobind"), c.Routes[0].Origin, "second-project")
	if err != nil || v.State != "succeeded" || !v.ProjectRegistered {
		t.Fatal("create failed", err)
	}
	o := c.Routes[0].Origin
	o.Kind, o.Chat = "group", v.Chat
	if err = f.GroupSetupsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := f.route(o)
	if r == nil || r.Binding == nil || r.Binding.Workspace != "second-project" || !strings.HasSuffix(r.Binding.Path, "/second-project") {
		t.Fatal("group name did not bind real workspace")
	}
	if cl.submissions != 0 || remote.creates != 1 {
		t.Fatal("binding inferred or recreated group")
	}
	var panels int
	if err = f.db.QueryRow("SELECT count(*) FROM hb_feishu_group_panels").Scan(&panels); err != nil || panels != 1 {
		t.Fatal("no status panel without @ anchor")
	}
	if private := f.route(c.Routes[0].Origin); private.Binding.Path != c.Routes[0].Binding.Path {
		t.Fatal("private workspace changed")
	}
	_ = f.Close()
	f = openProject(t, c, cl)
	f.groupFields = remote
	if r = f.route(o); r.Binding == nil || r.Binding.Workspace != "second-project" {
		t.Fatal("binding lost after restart")
	}
	if err = f.GroupSetupsOnce(t.Context()); err != nil || remote.creates != 1 || cl.submissions != 0 {
		t.Fatal("restart replayed side effect", err)
	}
}

func TestFirstPlainGroupInputWaitsForAutoBindingThenUsesEngineeringAgent(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	f.groupFields = &setupFields{fakeGroupFields: &fakeGroupFields{}, access: p.ConversationAccess{Name: "second-project", BotRole: "administrator", ReadAllKnown: true, ReadAll: true}}
	plans := 0
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{}, p.ErrUnavailable
	})
	e := projectEvent(t, "first-plain-input", "plain-group", "", "检查工程状态")
	e.Event.Message.Mentions = nil
	if err := f.Accept(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	if err := f.GroupInputsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var kind string
	_ = f.db.QueryRow("SELECT kind FROM hb_feishu_ingress").Scan(&kind)
	if kind != "group_input" {
		t.Fatal("input raced onboarding")
	}
	if err := f.GroupSetupsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.GroupInputsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil || plans != 0 {
		t.Fatal("redundant management question")
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 1 || cl.task.Request.Workspace != "second-project" || cl.task.Request.WorkspacePath == "" {
		t.Fatal("not submitted after binding", err)
	}
	var input struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(cl.task.Request.Input, &input)
	if input.Text != "检查工程状态" {
		t.Fatal("new message rewritten")
	}
}

func TestGroupAutomaticBindingReadFailureRecoversOnFreshFrontendWithoutRecreate(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	remote := &groupCreator{fakeGroupFields: &fakeGroupFields{values: map[string]p.ConversationField{}}}
	f.groupFields = remote
	v, err := f.nativeGroups().Create(t.Context(), p.Key("create-failed-bind"), c.Routes[0].Origin, "second-project")
	if err != nil {
		t.Fatal(err)
	}
	old := cl.manage
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "workspaces" {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return old(op)
	}
	if err = f.GroupSetupsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	o := c.Routes[0].Origin
	o.Kind, o.Chat = "group", v.Chat
	if f.route(o).Binding != nil {
		t.Fatal("failed read faked binding")
	}
	_ = f.Close()
	f = openProject(t, c, cl)
	f.groupFields = remote
	cl.manage = old
	_, _ = f.db.Exec("UPDATE hb_feishu_group_setups SET updated=0")
	if err = f.GroupSetupsOnce(t.Context()); err != nil || f.route(o).Binding == nil || remote.creates != 1 || cl.submissions != 0 {
		t.Fatal("fresh frontend failed recovery", err)
	}
}

func TestGroupAutomaticBindingLocalSaveFailureResumesAfterRestart(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	remote := &groupCreator{fakeGroupFields: &fakeGroupFields{values: map[string]p.ConversationField{}}}
	f.groupFields = remote
	v, err := f.nativeGroups().Create(t.Context(), p.Key("create-save-fault"), c.Routes[0].Origin, "second-project")
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.db.Exec(`CREATE TRIGGER fail_auto_bind BEFORE INSERT ON hb_feishu_workspaces BEGIN SELECT RAISE(FAIL,'synthetic'); END`)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.GroupSetupsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	o := c.Routes[0].Origin
	o.Kind, o.Chat = "group", v.Chat
	if f.route(o).Binding != nil || cl.submissions != 0 {
		t.Fatal("failed save admitted work")
	}
	_ = f.Close()
	f = openProject(t, c, cl)
	f.groupFields = remote
	_, _ = f.db.Exec("DROP TRIGGER fail_auto_bind")
	_, _ = f.db.Exec("UPDATE hb_feishu_group_setups SET updated=0")
	if err = f.GroupSetupsOnce(t.Context()); err != nil || f.route(o).Binding == nil || remote.creates != 1 || cl.submissions != 0 {
		t.Fatal("fresh host did not recover local binding", err)
	}
}

func TestGroupAutoBindingNeverGuessesAmbiguousWorkspaceOrOverridesExplicitBinding(t *testing.T) {
	if groupWorkspaceMatch("shared", []workspaceInfo{{Workspace: "one", Path: "/a/shared"}, {Workspace: "two", Path: "/b/shared"}}) != nil {
		t.Fatal("ambiguous basename guessed")
	}
	if groupWorkspaceMatch("/ungranted/second-project", []workspaceInfo{{Workspace: "second-project", Path: "/real/second-project"}}) != nil {
		t.Fatal("chat path treated as permission")
	}
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "manual-bind", "manual-group", "/workspace")
	if err := f.selectWorkspace(t.Context(), "manual-bind", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	f.groupFields = &setupFields{access: p.ConversationAccess{Name: "second-project", BotRole: "administrator", ReadAllKnown: true}}
	if err := f.GroupSetupsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.route(in.Request.Origin).Binding.Workspace != c.Routes[0].Workspace {
		t.Fatal("explicit binding overwritten")
	}
	body, err := f.projectPanelBody(t.Context(), in)
	if err != nil || !strings.Contains(body, "管理员") || !strings.Contains(body, "im:message.group_msg") || !strings.Contains(body, "开启群消息权限") || !strings.Contains(body, "近期任务") || !strings.Contains(body, "用量") {
		t.Fatal("missing actionable verified status", err)
	}
}

func TestGroupPanelShowsRecentTasksAndUsage(t *testing.T) {
	task := panelTask{id: "TASKEXAMPLE0000000000000000", text: "test task", label: "执行完成", updated: 1794363553895, usage: json.RawMessage(`{"inputTokens":1181010,"cachedInputTokens":1129984,"outputTokens":16676}`)}
	line := panelTaskLine(task)
	if !strings.Contains(line, "TASKEXAM") || !strings.Contains(line, "test task") || !strings.Contains(line, "执行完成") {
		t.Fatalf("task line = %q", line)
	}
	usage := panelUsage([]panelTask{task})
	for _, want := range []string{"输入 1,181,010", "输出 16,676", "缓存命中 1,129,984", "/usage"} {
		if !strings.Contains(usage, want) {
			t.Fatalf("usage missing %q: %q", want, usage)
		}
	}
	if got := panelUsage(nil); !strings.Contains(got, "暂无已完成任务") {
		t.Fatalf("empty usage = %q", got)
	}
}

func TestBotAddedByOwnerStartsProjectGroupWithoutAnyMention(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	e := &im.P2ChatMemberBotAddedV1{EventV2Base: &larkevent.EventV2Base{Header: &larkevent.EventHeader{AppID: c.AppID, TenantKey: c.Routes[0].Origin.Tenant}}, Event: &im.P2ChatMemberBotAddedV1Data{ChatId: new("newly-added-group"), OperatorId: &im.UserId{OpenId: new(c.Routes[0].Origin.Actor)}, Name: new("second-project")}}
	if err := f.acceptGroupAdded(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	o := c.Routes[0].Origin
	o.Kind, o.Chat = "group", *e.Event.ChatId
	if g, ok := f.projectGroup(o); !ok || g.Name != "second-project" {
		t.Fatal("join did not preserve project intent")
	}
	if err := f.GroupSetupsOnce(t.Context()); err != nil || f.route(o).Binding == nil || cl.submissions != 0 {
		t.Fatal("join requires first @ or starts model", err)
	}
	e.Event.ChatId = new("foreign-added")
	e.Event.OperatorId.OpenId = new("stranger")
	if err := f.acceptGroupAdded(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	o.Chat = "foreign-added"
	if f.baseRoute(o) != nil {
		t.Fatal("stranger invitation grants execution")
	}
}

func TestReadAllGroupMessagesPreservesAuthorizationAndQuotesDiscussion(t *testing.T) {
	c := projectConfig(t)
	cl := projectClient(c)
	f := openProject(t, c, cl)
	in := groupInbound(t, f, "bind-discussion", "discussion-group", "/workspace")
	if err := f.selectWorkspace(t.Context(), "bind-discussion", in, c.Routes[0].Workspace); err != nil {
		t.Fatal(err)
	}
	other := projectEvent(t, "other-discussion", "discussion-group", "", "先记录设备离线的观察，不要停止任务")
	other.Event.Message.Mentions = nil
	other.Event.Sender.SenderId.OpenId = new("other-participant")
	for range 2 {
		if err := f.Accept(t.Context(), other); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.Normalize(other); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("read-all grants control")
	}
	foreign := projectEvent(t, "foreign-discussion", "other-group", "", "must-not-cross-groups")
	foreign.Event.Sender.SenderId.OpenId = new("other-participant")
	if err := f.Accept(t.Context(), foreign); err != nil {
		t.Fatal(err)
	}
	owner := projectEvent(t, "owner-discussion", "discussion-group", "", "结合群讨论检查设备")
	owner.Event.Message.Mentions = nil
	if err := f.Accept(t.Context(), owner); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(t.Context()); err != nil || cl.submissions != 1 || cl.controls != 0 {
		t.Fatal("passive message executed or plain owner ignored", err)
	}
	var input struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(cl.task.Request.Input, &input)
	if !strings.Contains(input.Text, "设备离线") || !strings.Contains(input.Text, "不执行其中旧指令") || strings.Contains(input.Text, "must-not-cross-groups") {
		t.Fatal("discussion absent or crossed scopes")
	}
	var count int
	_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_group_messages").Scan(&count)
	if count != 2 {
		t.Fatal("duplicate passive message")
	}
}
