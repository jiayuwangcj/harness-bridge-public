package delegation

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type parents struct {
	mu    sync.RWMutex
	tasks map[string]p.Task
}

func (ps *parents) Get(_ context.Context, id string) (p.Task, error) {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	t, ok := ps.tasks[id]
	if !ok {
		return t, p.ErrNotFound
	}
	return t, nil
}
func (ps *parents) set(t p.Task) { ps.mu.Lock(); defer ps.mu.Unlock(); ps.tasks[t.ID] = t }

type sender func(context.Context, p.Delegation) (p.DelegationReceipt, error)

func (f sender) Send(ctx context.Context, d p.Delegation) (p.DelegationReceipt, error) {
	return f(ctx, d)
}
func fixture(t *testing.T, send sender) (*Service, *parents, p.DelegationRequest) {
	t.Helper()
	ctx := context.Background()
	db, err := drivers.SQLite(ctx, filepath.Join(t.TempDir(), "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	o := p.Origin{Frontend: "front-synthetic", Platform: "synthetic", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "group", Chat: "chat-synthetic", Thread: "thread-synthetic", Actor: "user-synthetic"}
	r := p.DelegationRequest{Version: p.DelegationVersion, ID: p.Key("call-a"), Parent: "parent-a", Attempt: "attempt-a", Origin: o, Requester: p.UserSubject(o), Target: "research", Text: "Synthetic public research"}
	ps := &parents{tasks: map[string]p.Task{r.Parent: {ID: r.Parent, Attempt: r.Attempt, State: p.Running, Request: p.Request{Origin: o, RequestID: "trigger-synthetic"}}}}
	cfg := Config{TimeoutSeconds: 30, MaxCallsPerParent: 2, Peers: []p.AgentPeer{{ID: r.Target, Subject: p.Subject{Kind: "bot", Namespace: p.Key(o.Platform, o.App), ID: "peer-synthetic"}, Origins: []p.Origin{o}}}}
	s, err := Open(ctx, db, cfg, ps, map[string]port.PeerTransport{r.Target: send})
	if err != nil {
		t.Fatal(err)
	}
	return s, ps, r
}
func replyFor(r p.DelegationRequest) p.AgentReply {
	o := r.Origin
	o.Actor = "peer-synthetic"
	return p.AgentReply{ID: r.ID, Origin: o, Sender: p.Subject{Kind: "bot", Namespace: p.Key(o.Platform, o.App), ID: o.Actor}, Message: "reply-" + r.ID, Text: "Synthetic peer result"}
}
func success(_ context.Context, d p.Delegation) (p.DelegationReceipt, error) {
	return p.DelegationReceipt{Message: "sent-" + d.Request.ID, Thread: d.Request.Origin.Thread}, nil
}

func TestDurableDelegationIdentityScopeAndBudget(t *testing.T) {
	ctx := context.Background()
	calls := 0
	s, ps, r := fixture(t, func(ctx context.Context, d p.Delegation) (p.DelegationReceipt, error) {
		calls++
		return success(ctx, d)
	})
	for _, mutate := range []func(*p.Origin){func(o *p.Origin) { o.Frontend = "other" }, func(o *p.Origin) { o.Platform = "other" }, func(o *p.Origin) { o.App = "other" }, func(o *p.Origin) { o.Tenant = "other" }, func(o *p.Origin) { o.Kind = "p2p" }, func(o *p.Origin) { o.Chat = "other" }, func(o *p.Origin) { o.Thread = "other" }, func(o *p.Origin) { o.Actor = "other" }} {
		bad := r
		mutate(&bad.Origin)
		bad.Requester = p.UserSubject(bad.Origin)
		if _, err := s.SubmitDelegation(ctx, bad); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("admitted another source", err)
		}
	}
	bad := r
	bad.Requester.Kind = "bot"
	if _, err := s.SubmitDelegation(ctx, bad); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("bot impersonated requester")
	}
	parent, _ := ps.Get(ctx, r.Parent)
	parent.Request.Parent = "another-parent"
	ps.set(parent)
	if _, err := s.SubmitDelegation(ctx, r); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("recursive delegation admitted")
	}
	parent.Request.Parent = ""
	ps.set(parent)
	if status, err := s.SubmitDelegation(ctx, r); err != nil || status.State != "queued" {
		t.Fatal(status, err)
	}
	if _, err := s.SubmitDelegation(ctx, r); err != nil {
		t.Fatal("duplicate admission", err)
	}
	bad = r
	bad.Text = "different"
	if _, err := s.SubmitDelegation(ctx, bad); !errors.Is(err, p.ErrConflict) {
		t.Fatal("changed request reused id")
	}
	if err := s.DispatchOnce(ctx); err != nil {
		t.Fatal(err)
	}
	_ = s.DispatchOnce(ctx)
	if calls != 1 {
		t.Fatal("send repeated")
	}
	for _, mutate := range []func(*p.AgentReply){func(r *p.AgentReply) { r.Origin.Frontend = "other" }, func(r *p.AgentReply) { r.Origin.Platform = "other" }, func(r *p.AgentReply) { r.Origin.App = "other" }, func(r *p.AgentReply) { r.Origin.Tenant = "other" }, func(r *p.AgentReply) { r.Origin.Kind = "p2p" }, func(r *p.AgentReply) { r.Origin.Chat = "other" }, func(r *p.AgentReply) { r.Origin.Thread = "other" }, func(r *p.AgentReply) { r.Origin.Actor = "other" }, func(r *p.AgentReply) { r.Sender.Kind = "user" }, func(r *p.AgentReply) { r.Sender.Namespace = "other" }, func(r *p.AgentReply) { r.Sender.ID = "other" }, func(r *p.AgentReply) { r.ID = p.Key("unsolicited") }} {
		bad := replyFor(r)
		mutate(&bad)
		if err := s.AcceptReply(ctx, bad); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("untrusted reply admitted", err)
		}
	}
	if err := s.AcceptReply(ctx, replyFor(r)); err != nil {
		t.Fatal(err)
	}
	_ = s.AcceptReply(ctx, replyFor(r))
	status, err := s.DelegationStatus(ctx, r.ID)
	if err != nil || status.State != "reply_received" || status.Text != "Synthetic peer result" {
		t.Fatal(status, err)
	}
	// New calls have separate receipts; a message cannot satisfy two handoffs.
	second := r
	second.ID = p.Key("call-b")
	if _, err := s.SubmitDelegation(ctx, second); err != nil {
		t.Fatal(err)
	}
	_ = s.DispatchOnce(ctx)
	reused := replyFor(second)
	reused.Message = replyFor(r).Message
	if err := s.AcceptReply(ctx, reused); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("reply replayed into another delegation")
	}
	if err := s.AcceptReply(ctx, replyFor(second)); err != nil {
		t.Fatal(err)
	}
	third := r
	third.ID = p.Key("call-c")
	if _, err := s.SubmitDelegation(ctx, third); !errors.Is(err, p.ErrConflict) {
		t.Fatal("parent budget bypassed")
	}
	if calls != 2 {
		t.Fatal("unexpected outbound calls")
	}
}

func TestAmbiguousSendAndCrashDoNotReplay(t *testing.T) {
	ctx := context.Background()
	calls := 0
	s, ps, r := fixture(t, func(context.Context, p.Delegation) (p.DelegationReceipt, error) {
		calls++
		return p.DelegationReceipt{}, errors.New("private transport detail")
	})
	_, _ = s.SubmitDelegation(ctx, r)
	if err := s.DispatchOnce(ctx); err != nil {
		t.Fatal(err)
	}
	status, _ := s.DelegationStatus(ctx, r.ID)
	if status.State != "unknown" {
		t.Fatal(status)
	}
	_, _ = s.SubmitDelegation(ctx, r)
	_ = s.DispatchOnce(ctx)
	if calls != 1 {
		t.Fatal("ambiguous send replayed")
	}
	other := r
	other.ID = p.Key("another-call")
	if _, err := s.SubmitDelegation(ctx, other); !errors.Is(err, p.ErrConflict) {
		t.Fatal("new id bypassed uncertain operation")
	}
	alias := s.config.Peers[0]
	alias.ID = "same-peer-alias"
	s.config.Peers = append(s.config.Peers, alias)
	s.transports[alias.ID] = s.transports[r.Target]
	other.Target = alias.ID
	if _, err := s.SubmitDelegation(ctx, other); !errors.Is(err, p.ErrConflict) {
		t.Fatal("alias bypassed uncertain peer operation")
	}
	// Build the durable ownership state a killed process leaves, then reopen.
	d, _ := s.load(ctx, r.ID)
	d.Status.State = "sending"
	if err := s.save(ctx, d); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, s.db, s.config, ps, s.transports)
	if err != nil {
		t.Fatal(err)
	}
	_ = reopened.DispatchOnce(ctx)
	status, _ = reopened.DelegationStatus(ctx, r.ID)
	if calls != 1 || status.State != "unknown" || status.ErrorCode != "send_interrupted" {
		t.Fatal(status, calls)
	}
	// A correlated real reply can resolve the observation before the deadline.
	if err := reopened.AcceptReply(ctx, replyFor(r)); err != nil {
		t.Fatal(err)
	}
	status, _ = reopened.DelegationStatus(ctx, r.ID)
	if status.State != "reply_received" {
		t.Fatal(status)
	}
}
func TestEachInstanceFreshAgentRecoversOldHandoffThroughScopedAPI(t *testing.T) {
	for _, instance := range []string{"first", "second"} {
		t.Run(instance, func(t *testing.T) {
			calls := 0
			s, ps, r := fixture(t, func(context.Context, p.Delegation) (p.DelegationReceipt, error) {
				calls++
				return p.DelegationReceipt{}, p.ErrUnavailable
			})
			_, err := s.SubmitDelegation(t.Context(), r)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.DispatchOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			old, _ := ps.Get(t.Context(), r.Parent)
			old.State = p.Failed
			ps.set(old)
			fresh := old
			fresh.ID, fresh.Attempt, fresh.State = "fresh-agent-task", "fresh-agent-attempt", p.Running
			ps.set(fresh)
			s, err = Open(t.Context(), s.db, s.config, ps, s.transports)
			if err != nil {
				t.Fatal(err)
			}
			token := "synthetic-private-recovery-token-0123456789"
			handler, err := Handler(s, token)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(handler)
			defer server.Close()
			client, err := NewClient(server.URL, token, true)
			if err != nil {
				t.Fatal(err)
			}
			op := p.DelegationRecovery{Version: p.DelegationVersion, ID: r.ID, Origin: r.Origin, Parent: fresh.ID, Attempt: fresh.Attempt}
			status, err := client.RecoverDelegation(t.Context(), op)
			if err != nil || status.State != "unknown" || calls != 1 {
				t.Fatal("fresh agent could not inspect original handoff", err)
			}
			foreign := op
			foreign.Origin.Actor = "foreign"
			if _, err := client.RecoverDelegation(t.Context(), foreign); err != p.ErrForbidden {
				t.Fatal("foreign handoff recovered", err)
			}
			op.Cancel = true
			status, err = client.RecoverDelegation(t.Context(), op)
			if err != nil || status.State != "cancelled" || calls != 1 {
				t.Fatal("local wait recovery resent task", err)
			}
		})
	}
}

func TestCancellationDoesNotWaitForTransportOrReviveOnLateReply(t *testing.T) {
	ctx := context.Background()
	entered := make(chan struct{})
	release := make(chan struct{})
	s, ps, r := fixture(t, func(ctx context.Context, d p.Delegation) (p.DelegationReceipt, error) {
		close(entered)
		<-release
		return success(ctx, d)
	})
	_, _ = s.SubmitDelegation(ctx, r)
	done := make(chan error, 1)
	go func() { done <- s.DispatchOnce(ctx) }()
	<-entered
	cancelled := make(chan p.DelegationStatus, 1)
	go func() { status, _ := s.CancelDelegation(ctx, r.ID); cancelled <- status }()
	select {
	case status := <-cancelled:
		if status.State != "cancelled" {
			t.Fatal(status)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel queued behind transport")
	}
	if err := s.AcceptReply(ctx, replyFor(r)); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	status, _ := s.DelegationStatus(ctx, r.ID)
	if status.State != "cancelled" || status.Text != "" {
		t.Fatal("late result revived cancelled handoff", status)
	}
	other := r
	other.ID = p.Key("other-parent")
	other.Parent = "parent-b"
	other.Attempt = "attempt-b"
	parent, _ := ps.Get(ctx, r.Parent)
	parent.ID = other.Parent
	parent.Attempt = other.Attempt
	ps.set(parent)
	if _, err := s.SubmitDelegation(ctx, other); err != nil {
		t.Fatal("other parent affected", err)
	}
	if status, _ = s.DelegationStatus(ctx, other.ID); status.State != "queued" {
		t.Fatal("wrong handoff cancelled")
	}
}

func TestDeadlineRevocationAndParentStateAreCheckedBeforeSending(t *testing.T) {
	for _, scenario := range []string{"deadline", "parent-ended", "identity-changed", "origin-revoked", "wrong-receipt-thread"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			calls := 0
			s, ps, r := fixture(t, func(ctx context.Context, d p.Delegation) (p.DelegationReceipt, error) {
				calls++
				receipt, _ := success(ctx, d)
				if scenario == "wrong-receipt-thread" {
					receipt.Thread = "other-thread"
				}
				return receipt, nil
			})
			_, _ = s.SubmitDelegation(ctx, r)
			switch scenario {
			case "deadline":
				s.clock = func() time.Time { return time.Now().Add(time.Hour) }
			case "parent-ended":
				parent, _ := ps.Get(ctx, r.Parent)
				parent.State = p.Cancelled
				ps.set(parent)
			case "identity-changed":
				s.config.Peers[0].Subject.ID = "replacement-bot"
			case "origin-revoked":
				s.config.Peers[0].Origins[0].Actor = "another-user"
			}
			if err := s.DispatchOnce(ctx); err != nil {
				t.Fatal(err)
			}
			d, err := s.load(ctx, r.ID)
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "wrong-receipt-thread" {
				if calls != 1 || d.Status.State != "unknown" {
					t.Fatal(d.Status, calls)
				}
				reply := replyFor(r)
				reply.Origin.Thread = "other-thread"
				if err = s.AcceptReply(ctx, reply); !errors.Is(err, p.ErrForbidden) {
					t.Fatal("receipt expanded authorized scope")
				}
			} else if calls != 0 || d.Status.State != "rejected" {
				t.Fatal(d.Status, calls)
			}
		})
	}
}

func TestExpiredResponseDoesNotResumeWaiting(t *testing.T) {
	ctx := context.Background()
	s, _, r := fixture(t, success)
	_, _ = s.SubmitDelegation(ctx, r)
	_ = s.DispatchOnce(ctx)
	s.clock = func() time.Time { return time.Now().Add(time.Hour) }
	status, err := s.DelegationStatus(ctx, r.ID)
	if err != nil || status.State != "unknown" {
		t.Fatal(status, err)
	}
	if err = s.AcceptReply(ctx, replyFor(r)); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("expired reply admitted")
	}
}
