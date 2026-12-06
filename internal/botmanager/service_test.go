package botmanager

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fakeParents struct{ task p.Task }

func (f fakeParents) Get(context.Context, string) (p.Task, error) { return f.task, nil }

type fakeProvisioner struct {
	begins    atomic.Int32
	polls     atomic.Int32
	beginErr  error
	poll      port.EnrollmentPoll
	challenge string
}

func (f *fakeProvisioner) Begin(context.Context) (port.EnrollmentChallenge, error) {
	f.begins.Add(1)
	return port.EnrollmentChallenge{Code: "private-device-synthetic", URL: "https://open.feishu.cn/page/cli?user_code=synthetic", Expires: time.Now().Add(10 * time.Minute), Interval: 5}, f.beginErr
}
func (f *fakeProvisioner) Poll(_ context.Context, ch port.EnrollmentChallenge) (port.EnrollmentPoll, error) {
	f.polls.Add(1)
	f.challenge = ch.Code
	return f.poll, nil
}

type fakeConnector struct {
	enroll  func(port.ManagedBot, func(p.Origin) error) error
	started chan struct{}
	running atomic.Bool
}

func (f *fakeConnector) Identity(context.Context, port.BotCredentials) (string, error) {
	return "bot-synthetic", nil
}
func (f *fakeConnector) Enroll(_ context.Context, b port.ManagedBot, commit func(p.Origin) error) error {
	if f.enroll != nil {
		return f.enroll(b, commit)
	}
	return nil
}
func (f *fakeConnector) Run(ctx context.Context, _ port.ManagedBot) error {
	f.running.Store(true)
	defer f.running.Store(false)
	if f.started != nil {
		close(f.started)
	}
	<-ctx.Done()
	return nil
}
func (f *fakeConnector) Connection(port.ManagedBot) string {
	if f.running.Load() {
		return "connected"
	}
	return "starting"
}
func (f *fakeConnector) URL(port.ManagedBot) string {
	return "https://applink.feishu.cn/client/bot/open?openId=synthetic"
}
func fixture(t *testing.T) (Config, fakeParents, *fakeProvisioner, *fakeConnector, p.BotOperation) {
	t.Helper()
	root := t.TempDir()
	accessDir := filepath.Join(root, "access")
	if os.Mkdir(accessDir, 0700) != nil {
		t.Fatal("mkdir")
	}
	origin := p.Origin{Frontend: "front-synthetic", Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "p2p", Chat: "chat-synthetic", Actor: "user-synthetic"}
	c := Config{StateDir: filepath.Join(root, "manager"), AccessFile: filepath.Join(accessDir, "access.json"), Owners: []Owner{{Origin: origin, Target: p.Target{Node: "node-synthetic", Provider: "echo-synthetic", Capability: "turn-synthetic"}, Workspace: "workspace-synthetic"}}}
	parents := fakeParents{p.Task{ID: "task-synthetic", Attempt: "attempt-synthetic", State: p.Running, Request: p.Request{Origin: origin}}}
	native := &fakeProvisioner{poll: port.EnrollmentPoll{State: "authorized", Credentials: port.BotCredentials{App: "child-app-synthetic", Secret: "private-app-secret-synthetic"}}}
	return c, parents, native, &fakeConnector{}, p.BotOperation{Version: p.BotManagementVersion, Action: "begin", Alias: "research", Parent: parents.task.ID, Attempt: parents.task.Attempt, Origin: origin}
}
func snapshot(s *Service, op p.BotOperation) (string, record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := p.Key(p.Fingerprint(op.Origin), op.Alias)
	return id, *s.journal.Records[id]
}
func openFixture(t *testing.T, c Config, parents fakeParents, native *fakeProvisioner, connector *fakeConnector) *Service {
	t.Helper()
	s, err := Open(c, native, connector, parents)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}
func TestEnrollmentDurabilityAndIndependentAccess(t *testing.T) {
	c, parents, native, connector, op := fixture(t)
	s := openFixture(t, c, parents, native, connector)
	ctx := context.Background()
	view, err := s.Operation(ctx, op)
	if err != nil || view[0].State != "awaiting_authorization" || view[0].VerificationURL == "" {
		t.Fatal("begin", err)
	}
	if _, err = s.Operation(ctx, op); err != nil || native.begins.Load() != 1 {
		t.Fatal("replayed creation")
	}
	second := op
	second.Alias = "second"
	if _, err = s.Operation(ctx, second); !errors.Is(err, p.ErrConflict) {
		t.Fatal("parallel alias bypassed enrollment bound")
	}
	if _, err = Open(c, native, connector, parents); !errors.Is(err, p.ErrConflict) {
		t.Fatal("second manager acquired journal")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openFixture(t, c, parents, native, connector)
	id, r := snapshot(s, op)
	s.step(ctx, id, r)
	if native.begins.Load() != 1 || native.polls.Load() != 1 || native.challenge != "private-device-synthetic" {
		t.Fatal("did not resume same device ceremony")
	}
	op.Action = "status"
	view, err = s.Operation(ctx, op)
	if err != nil || view[0].PairingCommand == "" || view[0].State != "authorized" {
		t.Fatal("missing pairing instruction")
	}
	raw, _ := json.Marshal(view)
	if strings.Contains(string(raw), "private-app-secret") || strings.Contains(string(raw), "private-device") {
		t.Fatal("credential leaked to tool result")
	}
	var paired p.Origin
	connector.enroll = func(bot port.ManagedBot, commit func(p.Origin) error) error {
		paired = p.Origin{Frontend: bot.ID, Platform: bot.Owner.Platform, App: bot.Credentials.App, Tenant: bot.Owner.Tenant, Kind: "p2p", Chat: "child-chat-synthetic", Actor: "child-user-synthetic"}
		return commit(paired)
	}
	id, r = snapshot(s, op)
	s.step(ctx, id, r)
	id, r = snapshot(s, op)
	if r.State != "configured" || r.Bot.PairCode != "" || r.Bot.Session == "" {
		t.Fatal("pairing not committed independently")
	}
	access := coordinator.FileAccess{Path: c.AccessFile}
	who, err := access.Authenticate(ctx, r.Bot.Token)
	if err != nil || who.ID != r.Bot.ID {
		t.Fatal("new frontend token not registered")
	}
	req := p.Request{Origin: paired, Target: r.Bot.Target, Workspace: r.Bot.Workspace, Session: r.Bot.Session}
	if access.Authorize(ctx, who, req) != nil {
		t.Fatal("exact route denied")
	}
	for _, mutate := range []func(*p.Request){func(r *p.Request) { r.Origin.Actor = "another" }, func(r *p.Request) { r.Origin.App = "another" }, func(r *p.Request) { r.Origin.Frontend = "another" }, func(r *p.Request) { r.Origin.Tenant = "another" }, func(r *p.Request) { r.Origin.Kind = "group" }, func(r *p.Request) { r.Origin.Chat = "another" }, func(r *p.Request) { r.Origin.Thread = "another" }, func(r *p.Request) { r.Workspace = "another" }, func(r *p.Request) { r.Target.Node = "another" }, func(r *p.Request) { r.Session = "another" }} {
		candidate := req
		mutate(&candidate)
		if access.Authorize(ctx, who, candidate) == nil {
			t.Fatal("accepted changed scope")
		}
	}
	data, err := privatefile.Read(c.AccessFile)
	if err != nil || strings.Contains(string(data), "private-app-secret") {
		t.Fatal("application secret in access projection")
	}
	if _, err = privatefile.Read(r.Bot.SecretFile); err != nil {
		t.Fatal("private app secret missing")
	}
	connector.started = make(chan struct{})
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.Run(runCtx) }()
	select {
	case <-connector.started:
	case <-time.After(3 * time.Second):
		t.Fatal("configured bot not started")
	}
	view, err = s.Operation(ctx, op)
	if err != nil || view[0].Connection != "connected" || view[0].PairingCommand != "" {
		t.Fatal("status mixed enrollment with connection")
	}
	cancel()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	op.Action = "cancel"
	if _, err = s.Operation(ctx, op); !errors.Is(err, p.ErrConflict) {
		t.Fatal("enrollment cancel disabled an already active bot")
	}
	op.Action = "begin"
	op.Alias = "second"
	if _, err = s.Operation(ctx, op); err != nil || native.begins.Load() != 2 {
		t.Fatal("could not create second independent bot")
	}
}
func TestLostBeginAndCrashNeverRepeat(t *testing.T) {
	for _, crash := range []bool{false, true} {
		t.Run(map[bool]string{false: "lost_response", true: "crashed_begin"}[crash], func(t *testing.T) {
			c, parents, native, connector, op := fixture(t)
			native.beginErr = p.ErrUnavailable
			s := openFixture(t, c, parents, native, connector)
			v, err := s.Operation(context.Background(), op)
			if err != nil || v[0].State != "unknown" {
				t.Fatal("uncertain begin incorrectly classified")
			}
			if crash {
				id, _ := snapshot(s, op)
				s.journal.Records[id].State = "creating"
				if s.save() != nil {
					t.Fatal("save")
				}
			}
			_ = s.Close()
			s = openFixture(t, c, parents, native, connector)
			v, err = s.Operation(context.Background(), op)
			if err != nil || v[0].State != "unknown" || native.begins.Load() != 1 {
				t.Fatal("creation replayed on resume")
			}
			op.Alias = "another"
			if _, err = s.Operation(context.Background(), op); !errors.Is(err, p.ErrConflict) {
				t.Fatal("unknown request bypassed with new alias")
			}
		})
	}
}
func TestFreshAgentInspectsAndCancelsOldEnrollmentOnEachInstance(t *testing.T) {
	for _, instance := range []string{"first", "second"} {
		t.Run(instance, func(t *testing.T) {
			c, parents, native, connector, op := fixture(t)
			native.beginErr = p.ErrUnavailable
			s := openFixture(t, c, parents, native, connector)
			if _, err := s.Operation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			_ = s.Close()
			parents.task.ID, parents.task.Attempt = "fresh-parent", "fresh-attempt"
			s = openFixture(t, c, parents, native, connector)
			fresh := op
			fresh.Parent, fresh.Attempt, fresh.Action = parents.task.ID, parents.task.Attempt, "status"
			status, err := s.Operation(t.Context(), fresh)
			if err != nil || len(status) != 1 || status[0].State != "unknown" || native.begins.Load() != 1 {
				t.Fatal("fresh agent repeated/concealed enrollment", err)
			}
			fresh.Action = "cancel"
			status, err = s.Operation(t.Context(), fresh)
			if err != nil || status[0].State != "cancelled" || native.begins.Load() != 1 {
				t.Fatal("fresh agent could not withdraw local enrollment", err)
			}
			fresh.Origin.Actor = "foreign"
			if _, err := s.Operation(t.Context(), fresh); err == nil {
				t.Fatal("foreign recovery succeeded")
			}
		})
	}
}
func TestRegistrationCannotReplaceManagementApplication(t *testing.T) {
	c, parents, native, connector, op := fixture(t)
	native.poll.Credentials.App = op.Origin.App
	s := openFixture(t, c, parents, native, connector)
	_, err := s.Operation(context.Background(), op)
	if err != nil {
		t.Fatal(err)
	}
	id, r := snapshot(s, op)
	s.step(context.Background(), id, r)
	_, r = snapshot(s, op)
	if r.State != "unknown" || r.Bot.Credentials.App != "" {
		t.Fatal("original management app admitted as child receiver")
	}
	if _, err = os.Stat(r.Bot.SecretFile); !os.IsNotExist(err) {
		t.Fatal("original credentials copied into child")
	}
}
func TestOwnerAttemptAndCancellationIsolation(t *testing.T) {
	c, parents, native, connector, op := fixture(t)
	s := openFixture(t, c, parents, native, connector)
	ctx := context.Background()
	for _, mutate := range []func(*p.BotOperation){func(op *p.BotOperation) { op.Attempt = "other" }, func(op *p.BotOperation) { op.Origin.Actor = "other" }, func(op *p.BotOperation) { op.Origin.App = "other" }, func(op *p.BotOperation) { op.Origin.Thread = "other" }} {
		candidate := op
		mutate(&candidate)
		if _, err := s.Operation(ctx, candidate); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("unauthorized management invocation")
		}
	}
	if native.begins.Load() != 0 {
		t.Fatal("unauthorized native request")
	}
	_, _ = s.Operation(ctx, op)
	id, r := snapshot(s, op)
	s.step(ctx, id, r)
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	var commitErr error
	connector.enroll = func(bot port.ManagedBot, commit func(p.Origin) error) error {
		close(entered)
		<-release
		commitErr = commit(p.Origin{Frontend: bot.ID, Platform: "feishu", App: bot.Credentials.App, Tenant: bot.Owner.Tenant, Kind: "p2p", Chat: "child-chat-synthetic", Actor: "child-user-synthetic"})
		return commitErr
	}
	id, r = snapshot(s, op)
	go func() { s.step(ctx, id, r); close(done) }()
	<-entered
	op.Action = "cancel"
	v, err := s.Operation(ctx, op)
	if err != nil || v[0].State != "cancelled" {
		t.Fatal("cancel blocked by enrollment")
	}
	close(release)
	<-done
	if !errors.Is(commitErr, p.ErrForbidden) {
		t.Fatal("late pairing resurrected cancelled bot")
	}
	var access coordinator.AccessBundle
	data, _ := privatefile.Read(c.AccessFile)
	_ = json.Unmarshal(data, &access)
	if len(access.Credentials) != 0 {
		t.Fatal("cancelled child granted access")
	}
}
func TestManagementHTTPRedactsAndDoesNotFollowRedirect(t *testing.T) {
	c, parents, native, connector, op := fixture(t)
	s := openFixture(t, c, parents, native, connector)
	token := strings.Repeat("m", 40)
	h, err := Handler(s, token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	client, err := NewClient(server.URL, token, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Operation(context.Background(), op); err != nil {
		t.Fatal(err)
	}
	bad, _ := NewClient(server.URL, strings.Repeat("x", 40), true)
	if _, err = bad.Operation(context.Background(), op); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("bad bearer allowed")
	}
	var leaked atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 307) }))
	defer redirect.Close()
	client, _ = NewClient(redirect.URL, token, true)
	if _, err = client.Operation(context.Background(), op); err == nil || leaked.Load() != 0 {
		t.Fatal("followed credential redirect")
	}
}
