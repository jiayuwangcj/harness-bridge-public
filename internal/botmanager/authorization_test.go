package botmanager

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type authorizationNative struct {
	*fakeProvisioner
	updates atomic.Int32
	err     error
}

func (n *authorizationNative) BeginAuthorization(context.Context, port.BotCredentials) (port.EnrollmentChallenge, error) {
	n.updates.Add(1)
	return port.EnrollmentChallenge{Code: "private-update-device", URL: "https://open.feishu.cn/page/cli?user_code=synthetic-update", Expires: time.Now().Add(10 * time.Minute), Interval: 1}, n.err
}

type permissionConnector struct {
	*fakeConnector
	granted atomic.Bool
	failed  atomic.Bool
	reads   atomic.Int32
}

func (c *permissionConnector) BotPermissions(context.Context, port.BotCredentials) (port.BotPermissionReport, error) {
	c.reads.Add(1)
	r := port.BotPermissionReport{Required: []string{"scope-synthetic"}}
	if !c.granted.Load() {
		r.Missing = []string{"scope-synthetic"}
	}
	if c.failed.Load() {
		return r, p.ErrUnavailable
	}
	return r, nil
}

func authorizationFixture(t *testing.T) (*Service, Config, fakeParents, *authorizationNative, *permissionConnector, p.BotOperation) {
	t.Helper()
	c, parents, native, connector, op := fixture(t)
	n := &authorizationNative{fakeProvisioner: native}
	reader := &permissionConnector{fakeConnector: connector}
	connector.enroll = func(bot port.ManagedBot, commit func(p.Origin) error) error {
		o := bot.Owner
		o.Frontend, o.App, o.Chat, o.Actor = bot.ID, bot.Credentials.App, "paired-chat-synthetic", "paired-user-synthetic"
		return commit(o)
	}
	s, err := Open(c, n, reader, parents)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if _, err := s.Operation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	id, r := snapshot(s, op)
	s.step(t.Context(), id, r)
	id, r = snapshot(s, op)
	s.step(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.State != "configured" {
		t.Fatal("fixture not configured")
	}
	return s, c, parents, n, reader, op
}

func TestAuthorizationSurvivesLostResponseRestartAndNewAgent(t *testing.T) {
	s, c, parents, native, reader, op := authorizationFixture(t)
	_, before := snapshot(s, op)
	op.Action = "authorize"
	native.poll.State = "pending"
	v, err := s.Operation(t.Context(), op)
	if err != nil || v[0].Permissions.State != "awaiting_authorization" || v[0].Permissions.VerificationURL == "" {
		t.Fatal("missing mobile link", err)
	}
	operation := v[0].Permissions.Operation
	// Treat the returned response as lost; a different active parent resumes.
	s.Close()
	parents.task.ID, parents.task.Attempt = "new-agent-task", "new-agent-attempt"
	op.Parent, op.Attempt = parents.task.ID, parents.task.Attempt
	s, err = Open(c, native, reader, parents)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	v, err = s.Operation(t.Context(), op)
	if err != nil || native.updates.Load() != 1 || v[0].Permissions.Operation != operation {
		t.Fatal("repeated update after response loss", err)
	}
	id, r := snapshot(s, op)
	s.stepAuthorization(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.Authorization.State != "awaiting_authorization" {
		t.Fatal("grant missing but marked ready")
	}
	native.poll.State = "authorized"
	s.stepAuthorization(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.Authorization.State != "missing" {
		t.Fatal("poll success mistaken for permission grant")
	}
	reader.granted.Store(true)
	s.stepAuthorization(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.Authorization.State != "granted" || r.Authorization.CheckedAt.IsZero() {
		t.Fatal("effective grants not verified")
	}
	old, _ := json.Marshal(before.Bot)
	now, _ := json.Marshal(r.Bot)
	if string(old) != string(now) || r.State != before.State || native.begins.Load() != 1 {
		t.Fatal("authorization replaced bot, session or enrollment")
	}
	op.Action = "status"
	v, err = s.Operation(t.Context(), op)
	raw, _ := json.Marshal(v)
	if err != nil || strings.Contains(string(raw), "private-update-device") || strings.Contains(string(raw), "private-app-secret") || v[0].Permissions.VerificationURL != "" {
		t.Fatal("private state or consumed link leaked")
	}
	reader.failed.Store(true)
	s.stepAuthorization(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.Authorization.State != "check_failed" || !r.Authorization.CheckedAt.IsZero() {
		t.Fatal("read failure reused stale grant")
	}
}

func TestAuthorizationUnknownDoesNotReplayAndCanRecoverByObservation(t *testing.T) {
	s, c, parents, native, reader, op := authorizationFixture(t)
	native.err = p.ErrUnavailable
	op.Action = "authorize"
	v, err := s.Operation(t.Context(), op)
	if err != nil || v[0].Permissions.State != "unknown" {
		t.Fatal("lost begin not unknown", err)
	}
	s.Close()
	s, err = Open(c, native, reader, parents)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Operation(t.Context(), op); err != nil || native.updates.Load() != 1 {
		t.Fatal("unknown update replayed", err)
	}
	id, r := snapshot(s, op)
	reader.granted.Store(true)
	s.stepAuthorization(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.Authorization.State != "granted" || native.updates.Load() != 1 {
		t.Fatal("independent read did not recover grant")
	}
}

func TestAuthorizationWrongAppDeniedAndOriginsIsolated(t *testing.T) {
	s, _, _, native, _, op := authorizationFixture(t)
	op.Action = "authorize"
	for _, change := range []func(*p.Origin){func(o *p.Origin) { o.Frontend = "other" }, func(o *p.Origin) { o.Platform = "other" }, func(o *p.Origin) { o.App = "other" }, func(o *p.Origin) { o.Tenant = "other" }, func(o *p.Origin) { o.Kind = "group" }, func(o *p.Origin) { o.Chat = "other" }, func(o *p.Origin) { o.Thread = "other" }, func(o *p.Origin) { o.Actor = "other" }} {
		other := op
		change(&other.Origin)
		if _, err := s.Operation(t.Context(), other); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("cross-origin authorization", err)
		}
	}
	if native.updates.Load() != 0 {
		t.Fatal("untrusted origin reached platform")
	}
	if _, err := s.Operation(t.Context(), op); err != nil {
		t.Fatal(err)
	}
	id, r := snapshot(s, op)
	credentials := r.Bot.Credentials
	native.poll.Credentials = port.BotCredentials{App: "another-synthetic-app", Secret: "another-private-secret"}
	s.stepAuthorization(t.Context(), id, r)
	_, r = snapshot(s, op)
	if r.Authorization.State != "app_mismatch" || r.Bot.Credentials != credentials {
		t.Fatal("different app adopted")
	}
}

func TestPermissionChecksContinueWhileBotIngressRuns(t *testing.T) {
	s, _, _, _, reader, op := authorizationFixture(t)
	reader.started = make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() { cancel(); <-done }()
	select {
	case <-reader.started:
	case <-time.After(3 * time.Second):
		t.Fatal("bot ingress not started")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_, r := snapshot(s, op)
		if r.Authorization != nil && r.Authorization.State == "missing" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("long-lived ingress blocked permission verification")
}

func TestAuthorizationFailureBoundaries(t *testing.T) {
	for _, state := range []string{"pending", "denied", "expired", "slow_down"} {
		t.Run(state, func(t *testing.T) {
			s, _, _, native, reader, op := authorizationFixture(t)
			op.Action = "authorize"
			if _, err := s.Operation(t.Context(), op); err != nil {
				t.Fatal(err)
			}
			id, r := snapshot(s, op)
			native.poll.State = state
			reader.failed.Store(true)
			s.stepAuthorization(t.Context(), id, r)
			_, r = snapshot(s, op)
			expect := state
			if state == "pending" || state == "slow_down" {
				expect = "awaiting_authorization"
			}
			if r.Authorization.State != expect || native.updates.Load() != 1 {
				t.Fatal("failure mistaken for ready or replayed", r.Authorization.State)
			}
			if state == "slow_down" && r.Authorization.Challenge.Interval != 6 {
				t.Fatal("slow_down ignored")
			}
		})
	}
	t.Run("intent_not_saved", func(t *testing.T) {
		s, c, _, native, _, op := authorizationFixture(t)
		path := filepath.Join(c.StateDir, "registry.json")
		if os.Remove(path) != nil || os.Mkdir(path, 0700) != nil {
			t.Fatal("fault setup")
		}
		op.Action = "authorize"
		if _, err := s.Operation(t.Context(), op); err == nil || native.updates.Load() != 0 {
			t.Fatal("update sent without durable intent")
		}
	})
}
