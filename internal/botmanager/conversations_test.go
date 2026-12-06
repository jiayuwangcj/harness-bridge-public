package botmanager

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func configuredGroupBot(t *testing.T) (*Service, Config, fakeParents, *fakeProvisioner, *fakeConnector, p.BotOperation, string, record) {
	t.Helper()
	c, parents, native, connector, op := fixture(t)
	c.Owners[0].ProjectGroups = true
	c.Owners[0].Workspaces = []string{"other-project"}
	c.Owners[0].Targets = []p.ExecutionChoice{{ID: "second", Target: p.Target{Node: "other-node", Provider: "other-harness", Capability: "turn-synthetic"}, Workspaces: []string{"other-project"}}}
	s := openFixture(t, c, parents, native, connector)
	if _, err := s.Operation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	id, r := snapshot(s, op)
	s.step(t.Context(), id, r)
	connector.enroll = func(bot port.ManagedBot, commit func(p.Origin) error) error {
		o := bot.Owner
		o.Frontend = bot.ID
		o.App = bot.Credentials.App
		o.Chat = "paired-private"
		o.Actor = "paired-app-scoped-actor"
		return commit(o)
	}
	id, r = snapshot(s, op)
	s.step(t.Context(), id, r)
	id, r = snapshot(s, op)
	if r.State != "configured" {
		t.Fatal("fixture pairing failed")
	}
	return s, c, parents, native, connector, op, id, r
}

func TestGroupEnrollmentExportsExactDurableGrantsAndRevocation(t *testing.T) {
	s, c, parents, native, connector, _, id, r := configuredGroupBot(t)
	o := *r.Bot.Origin
	o.Kind = "group"
	o.Chat = "project-group"
	for range 2 {
		if err := s.registerConversation(t.Context(), id, o); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.journal.Records[id].Bot.Conversations) != 1 || native.begins.Load() != 1 {
		t.Fatal("duplicate enrollment/creation")
	}
	access := coordinator.FileAccess{Path: c.AccessFile}
	who, err := access.Authenticate(t.Context(), r.Bot.Token)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []p.Target{r.Bot.Target, c.Owners[0].Targets[0].Target} {
		base := p.ConversationSession(r.Bot.Session, o)
		if target != r.Bot.Target {
			base = p.ChoiceSession(base, target)
		}
		for _, thread := range []string{"", "thread-a", "thread-b"} {
			origin := o
			origin.Thread = thread
			session := base
			if thread != "" {
				session = p.Key(session, thread)
			}
			for _, workspace := range []string{r.Bot.Workspace, "other-project"} {
				current := session
				if workspace != r.Bot.Workspace {
					current = p.WorkspaceSession(current, workspace)
				}
				request := p.Request{Origin: origin, Target: target, Workspace: workspace, Session: current}
				if err := access.Authorize(t.Context(), who, request); err != nil {
					t.Fatal("exact group/target/workspace/thread unavailable", err)
				}
			}
		}
	}
	for _, mutate := range []func(*p.Origin){
		func(v *p.Origin) { v.Actor = r.Bot.Owner.Actor }, func(v *p.Origin) { v.Actor = "stranger" }, func(v *p.Origin) { v.App = "other-app" }, func(v *p.Origin) { v.Tenant = "other-tenant" }, func(v *p.Origin) { v.Frontend = "other-bot" }, func(v *p.Origin) { v.Thread = "thread-a" }, func(v *p.Origin) { v.Kind = "p2p" },
	} {
		other := o
		mutate(&other)
		if err := s.registerConversation(t.Context(), id, other); err == nil {
			t.Fatal("foreign enrollment accepted")
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openFixture(t, c, parents, native, connector)
	if err := s.registerConversation(t.Context(), id, o); err != nil || len(s.journal.Records[id].Bot.Conversations) != 1 {
		t.Fatal("restart/new caller recovery failed", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	c.Owners[0].ProjectGroups = false
	_ = openFixture(t, c, parents, native, connector)
	request := p.Request{Origin: o, Target: r.Bot.Target, Workspace: r.Bot.Workspace, Session: p.ConversationSession(r.Bot.Session, o)}
	if err := access.Authorize(t.Context(), who, request); err == nil {
		t.Fatal("revoked group mode retained grant")
	}
}

func TestGroupGrantProjectionFailureRecoversWithoutEnrollmentReplay(t *testing.T) {
	s, c, parents, native, connector, _, id, r := configuredGroupBot(t)
	o := *r.Bot.Origin
	o.Kind = "group"
	o.Chat = "project-group"
	block := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(block, []byte("not-a-directory"), 0600); err != nil {
		t.Fatal(err)
	}
	s.config.AccessFile = filepath.Join(block, "access.json")
	if err := s.registerConversation(t.Context(), id, o); err == nil {
		t.Fatal("expected projection failure")
	}
	if len(s.journal.Records[id].Bot.Conversations) != 1 {
		t.Fatal("lost durable admission evidence")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openFixture(t, c, parents, native, connector)
	if err := s.registerConversation(t.Context(), id, o); err != nil || native.begins.Load() != 1 {
		t.Fatal("projection repair repeated creation", err)
	}
	raw, err := os.ReadFile(c.AccessFile)
	if err != nil {
		t.Fatal(err)
	}
	var bundle coordinator.AccessBundle
	if json.Unmarshal(raw, &bundle) != nil || len(bundle.Grants) != 4 {
		t.Fatal("incomplete exact projection")
	}
}
