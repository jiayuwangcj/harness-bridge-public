package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdmissionSQLite(t *testing.T)     { admissionContract(t, localDB(t)) }
func TestAdmissionPostgreSQL(t *testing.T) { admissionContract(t, postgresDB(t)) }
func admissionContract(t *testing.T, db *sql.DB) {
	ctx := t.Context()
	limits := sqlstore.QueueLimits{Total: 6, Node: 4, Session: 2}
	s, err := sqlstore.New(ctx, db, limits)
	check(t, err)
	n, err := s.Register(ctx, descriptor("alpha"))
	check(t, err)
	_, err = s.Register(ctx, descriptor("beta"))
	check(t, err)
	who := p.Principal{ID: "frontend-a", Role: "frontend"}
	r := request(who.ID, n.ID, "compute", "test.compute.v1")
	r.Session = "session-a"
	first, err := s.Submit(ctx, who, r)
	check(t, err)
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for range 12 {
		wg.Go(func() {
			next := r
			next.RequestID = p.ID()
			_, e := s.Submit(ctx, who, next)
			if e == nil {
				accepted.Add(1)
			} else if !errors.Is(e, p.ErrQueueFull) {
				t.Errorf("unexpected admission error: %v", e)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 1 {
		t.Fatal("non-atomic session admission", accepted.Load())
	}
	retry, err := s.Submit(ctx, who, r)
	check(t, err)
	if retry.ID != first.ID {
		t.Fatal("full queue rejected/replayed idempotent retry")
	}
	changed := r
	changed.Input = []byte(`{"text":"changed"}`)
	if _, err = s.Submit(ctx, who, changed); !errors.Is(err, p.ErrConflict) {
		t.Fatal("queue hid fingerprint conflict", err)
	}
	task, err := s.Claim(ctx, n.ID, n.Epoch)
	check(t, err)
	if task == nil {
		t.Fatal("no claim")
	}
	check(t, s.Record(ctx, n.ID, n.Epoch, p.Event{TaskID: task.ID, Attempt: task.Attempt, Sequence: 1, State: p.Unknown, Result: &p.Result{ErrorCode: "test_uncertain"}}))
	r.RequestID = p.ID()
	if _, err = s.Submit(ctx, who, r); !errors.Is(err, p.ErrQueueFull) {
		t.Fatal("unknown task bypassed limit", err)
	}
	s, err = sqlstore.New(ctx, db, limits)
	check(t, err)
	if _, err = s.Submit(ctx, who, r); !errors.Is(err, p.ErrQueueFull) {
		t.Fatal("restart reset admission", err)
	}
	for i := 0; i < 2; i++ {
		r.Session = p.ID()
		r.RequestID = p.ID()
		_, err = s.Submit(ctx, who, r)
		check(t, err)
	}
	r.Session = p.ID()
	r.RequestID = p.ID()
	if _, err = s.Submit(ctx, who, r); !errors.Is(err, p.ErrQueueFull) {
		t.Fatal("node cap bypassed", err)
	}
	r.Target.Node = "beta"
	for range 2 {
		r.RequestID = p.ID()
		r.Session = p.ID()
		_, err = s.Submit(ctx, who, r)
		check(t, err)
	}
	r.RequestID = p.ID()
	if _, err = s.Submit(ctx, who, r); !errors.Is(err, p.ErrQueueFull) {
		t.Fatal("total cap bypassed", err)
	}
	var queuedID string
	rows, err := db.QueryContext(ctx, "SELECT id FROM hb_tasks WHERE state='queued' AND node_id='beta' LIMIT 1")
	check(t, err)
	if rows.Next() {
		check(t, rows.Scan(&queuedID))
	}
	rows.Close()
	_, err = s.QueueControl(ctx, queuedID, p.Control{ID: p.ID(), Kind: "cancel"})
	check(t, err)
	_, err = s.Submit(ctx, who, r)
	check(t, err)
}
func TestWatchdogRetainsBusyInvocationAndAllowsFreshQueries(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	worker := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(_ context.Context, in port.Invocation) (p.Result, error) {
		close(entered)
		<-release
		return p.Result{Output: []byte(`{"text":"terminal proof"}`)}, nil
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": worker})
	e.executors["alpha"].Watchdog = node.WatchdogOptions{WarnAfterSeconds: 1, MaxRunSeconds: 2}
	defer close(release)
	task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
	check(t, err)
	<-entered
	eventually(t, func() bool {
		v, err := e.clients["frontend-a"].Get(t.Context(), task.ID)
		return err == nil && v.State == p.Unknown && v.Result != nil && v.Result.ErrorCode == "provider_watchdog_timeout"
	})
	events, err := e.clients["frontend-a"].Events(t.Context(), task.ID, 0)
	check(t, err)
	for _, event := range events {
		if event.Result != nil && event.Result.ErrorCode == "provider_no_progress" {
			t.Fatal("watchdog exposed silence before the execution deadline")
		}
	}
	fresh := *e.clients["frontend-a"]
	v, err := fresh.Get(t.Context(), task.ID)
	check(t, err)
	if v.State != p.Unknown {
		t.Fatal("lost timeout")
	}
	next, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "compute", "test.compute.v1"))
	check(t, err)
	time.Sleep(100 * time.Millisecond)
	v, err = e.clients["frontend-a"].Get(t.Context(), next.ID)
	check(t, err)
	if v.State != p.Queued || worker.calls.Load() != 1 {
		t.Fatal("watchdog released uncertain workspace or replayed work")
	}
	if _, err = e.clients["frontend-b"].Get(t.Context(), task.ID); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("diagnostic leaked cross-origin", err)
	}
}

func TestQueueFullSurvivesHTTPBoundaryAndDoesNotBlockControl(t *testing.T) {
	s, err := sqlstore.New(t.Context(), localDB(t), sqlstore.QueueLimits{Node: 1})
	check(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	worker := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
		close(entered)
		select {
		case <-release:
			return p.Result{}, nil
		case <-ctx.Done():
			return p.Result{}, ctx.Err()
		}
	}}
	e := clusterStore(t, map[string]*provider{"alpha/agent": worker}, s)
	defer close(release)
	first, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
	check(t, err)
	<-entered
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	if _, err = e.clients["frontend-a"].Submit(t.Context(), r); !errors.Is(err, p.ErrQueueFull) {
		t.Fatal("HTTP 429 lost queue error", err)
	}
	_, err = e.clients["frontend-a"].Control(t.Context(), first.ID, p.Control{ID: p.ID(), Kind: "cancel"})
	check(t, err)
	if worker.calls.Load() != 1 {
		t.Fatal("control replayed model")
	}
}

func TestNativeActivityAndSilenceDoNotCreateTaskEvents(t *testing.T) {
	active := atomic.Bool{}
	active.Store(true)
	entered, release := make(chan struct{}), make(chan struct{})
	worker := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
		if in.Activity == nil {
			return p.Result{}, p.ErrUnsupported
		}
		if err := in.Observe(p.Result{Phase: "running", Model: "synthetic-model"}); err != nil {
			return p.Result{}, err
		}
		close(entered)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-release:
				return p.Result{}, nil
			case <-ctx.Done():
				return p.Result{}, ctx.Err()
			case <-ticker.C:
				if active.Load() {
					if err := in.Activity(); err != nil {
						return p.Result{}, err
					}
				}
			}
		}
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": worker})
	e.executors["alpha"].Watchdog = node.WatchdogOptions{WarnAfterSeconds: 1, MaxRunSeconds: 8}
	defer close(release)
	task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
	check(t, err)
	<-entered
	time.Sleep(2200 * time.Millisecond)
	got, err := e.clients["frontend-a"].Get(t.Context(), task.ID)
	check(t, err)
	if got.State != p.Running || got.Result == nil || got.Result.ErrorCode != "" || got.Sequence > 4 {
		t.Fatal("active tools falsely stalled or emitted heartbeats", got.State, got.Sequence)
	}
	sequence := got.Sequence
	active.Store(false)
	time.Sleep(2200 * time.Millisecond)
	got, err = e.clients["frontend-a"].Get(t.Context(), task.ID)
	check(t, err)
	if got.State != p.Running || got.Sequence != sequence || got.Result == nil || got.Result.Model != "synthetic-model" || got.Result.ErrorCode != "" {
		t.Fatal("silence changed the running task", got.State, got.Sequence, got.Result)
	}
	active.Store(true)
	time.Sleep(200 * time.Millisecond)
	got, err = e.clients["frontend-a"].Get(t.Context(), task.ID)
	check(t, err)
	if got.Sequence != sequence || worker.calls.Load() != 1 {
		t.Fatal("recovery duplicated work or durable events")
	}
}
func TestNativeActivityCannotExtendHardExecutionDeadline(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	worker := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
		close(entered)
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-release:
				return p.Result{}, nil
			case <-ticker.C:
				if err := in.Activity(); err != nil {
					return p.Result{}, err
				}
			}
		}
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": worker})
	e.executors["alpha"].Watchdog = node.WatchdogOptions{WarnAfterSeconds: 1, MaxRunSeconds: 2}
	defer close(release)
	task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
	check(t, err)
	<-entered
	eventually(t, func() bool {
		events, err := e.clients["frontend-a"].Events(t.Context(), task.ID, 0)
		if err != nil {
			return false
		}
		for _, event := range events {
			if event.State == p.Unknown && event.Result != nil && event.Result.ErrorCode == "provider_watchdog_timeout" {
				return true
			}
		}
		return false
	})
	if worker.calls.Load() != 1 {
		t.Fatal("hard limit replayed invocation")
	}
}
