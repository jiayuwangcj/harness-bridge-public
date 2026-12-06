package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/direct"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/nodelink"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/delivery"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func localDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "state.sqlite"))
	check(t, err)
	t.Cleanup(func() { db.Close() })
	return db
}
func localStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	store, err := sqlstore.New(t.Context(), localDB(t))
	check(t, err)
	return store
}
func eventually(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition did not converge")
}
func origin(frontend string) p.Origin {
	return p.Origin{Frontend: frontend, Platform: "test-chat", App: "test-app", Tenant: "test-tenant", Kind: "group", Chat: "test-chat", Thread: "test-thread", Actor: "test-user"}
}
func request(frontend, nodeID, providerID, capability string) p.Request {
	return p.Request{Version: p.Version, RequestID: p.ID(), Origin: origin(frontend), Target: p.Target{Node: nodeID, Provider: providerID, Capability: capability}, Workspace: "primary", Input: json.RawMessage(`{"text":"test"}`)}
}
func descriptor(id string) p.Node {
	return p.Node{ID: id, Incarnation: p.ID(), Slots: 2, Providers: []p.Provider{{ID: "compute", Capabilities: []p.Capability{{ID: "test.compute.v1", Kind: "compute", Controls: []string{"cancel", "steer"}, InputSchema: json.RawMessage(`{"type":"object"}`)}}}}, Workspaces: []p.Workspace{{ID: "primary", Resource: id + "-worktree"}, {ID: "alias", Resource: id + "-worktree"}, {ID: "secondary", Resource: id + "-other"}}, Pools: []p.Pool{{ID: "test-account", Capacity: 2}}}
}

type provider struct {
	contextReceive       bool
	exportContext        func(context.Context, p.AgentOperation, string) (p.ContextSnapshot, error)
	reconcile            func(context.Context, port.Invocation) (p.Outcome, error)
	manage               func(context.Context, p.AgentOperation, string) (p.AgentResponse, error)
	id, capability, kind string
	calls                atomic.Int64
	run                  func(context.Context, port.Invocation) (p.Result, error)
}

func (x *provider) SupportsContext() bool { return x.contextReceive }
func (x *provider) ExportContext(ctx context.Context, op p.AgentOperation, path string) (p.ContextSnapshot, error) {
	if x.exportContext == nil {
		return p.ContextSnapshot{}, p.ErrUnsupported
	}
	return x.exportContext(ctx, op, path)
}
func (x *provider) Reconcile(ctx context.Context, in port.Invocation) (p.Outcome, error) {
	if x.reconcile == nil {
		return p.Outcome{}, p.ErrUnsupported
	}
	return x.reconcile(ctx, in)
}
func (x *provider) Descriptor() p.Provider {
	management := ""
	if x.manage != nil || x.exportContext != nil || x.contextReceive {
		management = p.AgentVersion
	}
	return p.Provider{ID: x.id, Management: management, Capabilities: []p.Capability{{ID: x.capability, Kind: x.kind, Controls: []string{"cancel", "steer"}, InputSchema: json.RawMessage(`{"type":"object"}`)}}}
}
func (x *provider) Manage(ctx context.Context, op p.AgentOperation, path string) (p.AgentResponse, error) {
	if x.manage == nil {
		return p.AgentResponse{}, p.ErrUnsupported
	}
	return x.manage(ctx, op, path)
}
func (x *provider) Execute(ctx context.Context, i port.Invocation) (p.Outcome, error) {
	x.calls.Add(1)
	if x.run != nil {
		result, err := x.run(ctx, i)
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return p.Outcome{State: p.Cancelled, Result: p.Result{ErrorCode: "test_native_cancelled"}}, nil
		}
		return p.Outcome{State: p.Succeeded, Result: result}, err
	}
	return p.Outcome{State: p.Succeeded, Result: p.Result{Output: i.Task.Request.Input}}, nil
}
func (x *provider) Control(context.Context, port.Invocation, p.Control) error { return nil }

type environment struct {
	ctx        context.Context
	cancel     context.CancelFunc
	store      *sqlstore.Store
	service    *coordinator.Service
	server     *httptest.Server
	clients    map[string]*client.Client
	providers  map[string]*provider
	connectors map[string]*nodelink.Connector
	executors  map[string]*node.Executor
	hub        *nodelink.Hub
}

func cluster(t *testing.T, custom map[string]*provider) *environment {
	return clusterStore(t, custom, localStore(t))
}
func clusterStore(t *testing.T, custom map[string]*provider, store *sqlstore.Store) *environment {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	e := &environment{ctx: ctx, cancel: cancel, store: store, clients: map[string]*client.Client{}, providers: map[string]*provider{}, connectors: map[string]*nodelink.Connector{}, executors: map[string]*node.Executor{}}
	tokens := coordinator.Tokens{}
	acl := coordinator.ACL{}
	for _, f := range []string{"frontend-a", "frontend-b"} {
		tokens = append(tokens, coordinator.Credential{ID: f, Role: "frontend", Token: strings.Repeat(f, 5)})
	}
	for _, n := range []string{"alpha", "beta"} {
		tokens = append(tokens, coordinator.Credential{ID: n, Role: "node", Token: strings.Repeat(n, 12)})
	}
	for _, subject := range []string{"frontend-a", "frontend-b", "alpha", "beta"} {
		for _, f := range []string{"frontend-a", "frontend-b"} {
			for _, n := range []string{"alpha", "beta"} {
				for _, kind := range []string{"compute", "agent"} {
					for _, w := range []string{"primary", "secondary"} {
						acl = append(acl, coordinator.Grant{Subject: subject, Origin: origin(f), Target: p.Target{Node: n, Provider: kind, Capability: "test." + kind + ".v1"}, Workspace: w})
					}
				}
			}
		}
	}
	e.service = &coordinator.Service{Store: e.store, Policy: acl}
	api := &httpapi.API{Service: e.service, Auth: tokens}
	mux := api.Handler()
	hub := &nodelink.Hub{Store: e.store, Auth: tokens}
	api.Manager = hub
	e.hub = hub
	mux.Handle("GET /v1/nodes/connect", hub)
	e.server = httptest.NewServer(mux)
	for _, f := range []string{"frontend-a", "frontend-b"} {
		c, err := client.New(e.server.URL, strings.Repeat(f, 5))
		check(t, err)
		e.clients[f] = c
	}
	var wg sync.WaitGroup
	for _, n := range []string{"alpha", "beta"} {
		r := registry.New()
		for _, kind := range []string{"compute", "agent"} {
			key := n + "/" + kind
			implementation := custom[key]
			if implementation == nil {
				implementation = &provider{id: kind, capability: "test." + kind + ".v1", kind: kind}
			}
			check(t, r.Register(implementation))
			e.providers[key] = implementation
		}
		journal, err := node.NewJournal(ctx, localDB(t))
		check(t, err)
		peer, err := client.New(e.server.URL, strings.Repeat(n, 12))
		check(t, err)
		executor, err := node.NewExecutor(ctx, n, 2, r, journal, []node.LocalWorkspace{{ID: "primary", Path: t.TempDir(), Resource: n + "-primary"}, {ID: "secondary", Path: t.TempDir(), Resource: n + "-secondary"}}, nil, peer)
		check(t, err)
		e.executors[n] = executor
		connector := &nodelink.Connector{URL: "ws" + strings.TrimPrefix(e.server.URL, "http") + "/v1/nodes/connect", Token: strings.Repeat(n, 12), Executor: executor}
		e.connectors[n] = connector
		wg.Go(func() {
			if err := connector.Run(ctx); err != nil && ctx.Err() == nil {
				t.Errorf("connector: %v", err)
			}
		})
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		e.server.Close()
		wait, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		for _, executor := range e.executors {
			_ = executor.Wait(wait)
		}
	})
	eventually(t, func() bool { nodes, err := e.store.Nodes(ctx); return err == nil && len(nodes) == 2 })
	return e
}
func terminal(t *testing.T, c *client.Client, id string) p.Task {
	t.Helper()
	var result p.Task
	var lastErr error
	t.Cleanup(func() {
		if t.Failed() {
			code := ""
			if result.Result != nil {
				code = result.Result.ErrorCode
			}
			t.Logf("last task observation: state=%s sequence=%d code=%s query_error=%v", result.State, result.Sequence, code, lastErr)
		}
	})
	eventually(t, func() bool {
		result, lastErr = c.Get(t.Context(), id)
		return lastErr == nil && result.State.Terminal()
	})
	return result
}

func TestManyToManyRoutesAndResultIsolation(t *testing.T) {
	e := cluster(t, nil)
	for _, f := range []string{"frontend-a", "frontend-b"} {
		for _, n := range []string{"alpha", "beta"} {
			for _, kind := range []string{"compute", "agent"} {
				r := request(f, n, kind, "test."+kind+".v1")
				task, err := e.clients[f].Submit(t.Context(), r)
				check(t, err)
				duplicate, err := e.clients[f].Submit(t.Context(), r)
				check(t, err)
				if duplicate.ID != task.ID {
					t.Fatal("duplicate created another task")
				}
				if got := terminal(t, e.clients[f], task.ID); got.State != p.Succeeded || got.Request.Target != r.Target {
					t.Fatalf("incorrect target/result: %+v", got)
				}
				r.Input = json.RawMessage(`{"changed":true}`)
				_, err = e.clients[f].Submit(t.Context(), r)
				if !errors.Is(err, p.ErrConflict) {
					t.Fatalf("request mutation accepted: %v", err)
				}
			}
		}
	}
	for _, f := range []string{"frontend-a", "frontend-b"} {
		deliveries, err := e.clients[f].Deliveries(t.Context())
		check(t, err)
		if len(deliveries) != 4 {
			t.Fatalf("deliveries: got %d", len(deliveries))
		}
		for _, d := range deliveries {
			if d.Origin.Frontend != f {
				t.Fatal("result leaked to another frontend")
			}
			check(t, e.clients[f].AckDelivery(t.Context(), d.ID))
		}
	}
	for key, implementation := range e.providers {
		if implementation.calls.Load() != 2 {
			t.Fatalf("%s executed %d times", key, implementation.calls.Load())
		}
	}
}

func TestControlBypassesBusyExecutionAndDoesNotCancelOtherTasks(t *testing.T) {
	started := make(chan struct{})
	block := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(ctx context.Context, _ port.Invocation) (p.Result, error) {
		close(started)
		<-ctx.Done()
		return p.Result{}, ctx.Err()
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": block})
	r := request("frontend-a", "alpha", "agent", "test.agent.v1")
	task, err := e.clients["frontend-a"].Submit(t.Context(), r)
	check(t, err)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("provider did not start")
	}
	other := request("frontend-b", "alpha", "compute", "test.compute.v1")
	other.Workspace = "secondary"
	parallel, err := e.clients["frontend-b"].Submit(t.Context(), other)
	check(t, err)
	if result := terminal(t, e.clients["frontend-b"], parallel.ID); result.State != p.Succeeded {
		t.Fatal("independent task blocked")
	}
	_, err = e.clients["frontend-b"].Control(t.Context(), task.ID, p.Control{ID: p.ID(), Kind: "cancel"})
	if !errors.Is(err, p.ErrForbidden) {
		t.Fatal("another frontend controlled task")
	}
	control := p.Control{ID: p.ID(), Kind: "cancel"}
	begin := time.Now()
	_, err = e.clients["frontend-a"].Control(t.Context(), task.ID, control)
	check(t, err)
	if begin.Add(time.Second).Before(time.Now()) {
		t.Fatal("control HTTP request waited for inference")
	}
	if result := terminal(t, e.clients["frontend-a"], task.ID); result.State != p.Cancelled {
		t.Fatal("cancel did not terminate the corresponding invocation")
	}
}

func TestNodeDelegationBothDirections(t *testing.T) {
	run := func(ctx context.Context, i port.Invocation) (p.Result, error) {
		target := "alpha"
		if i.Task.Request.Target.Node == "alpha" {
			target = "beta"
		}
		r := request(i.Task.Request.Origin.Frontend, target, "compute", "test.compute.v1")
		r.Origin = i.Task.Request.Origin
		r.Parent = i.Task.ID
		child, err := i.Peers.Submit(ctx, r)
		if err != nil {
			return p.Result{}, err
		}
		for {
			result, err := i.Peers.Get(ctx, child.ID)
			if err != nil {
				return p.Result{}, err
			}
			if result.State.Terminal() {
				return p.Result{Output: json.RawMessage(`{"delegated":true}`)}, nil
			}
			select {
			case <-ctx.Done():
				return p.Result{}, ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	e := cluster(t, map[string]*provider{"alpha/agent": {id: "agent", capability: "test.agent.v1", kind: "agent", run: run}, "beta/agent": {id: "agent", capability: "test.agent.v1", kind: "agent", run: run}})
	for _, n := range []string{"alpha", "beta"} {
		task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", n, "agent", "test.agent.v1"))
		check(t, err)
		if got := terminal(t, e.clients["frontend-a"], task.ID); got.State != p.Succeeded {
			t.Fatalf("delegation failed: %+v", got)
		}
	}
}

func TestDirectModeWithoutHubOrPostgres(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := localStore(t)
	r := registry.New()
	implementation := &provider{id: "custom-provider", capability: "custom.capability.v7", kind: "custom-kind"}
	check(t, r.Register(implementation))
	journal, err := node.NewJournal(ctx, localDB(t))
	check(t, err)
	executor, err := node.NewExecutor(ctx, "standalone", 1, r, journal, []node.LocalWorkspace{{ID: "primary", Path: t.TempDir(), Resource: "standalone-tree"}}, nil, nil)
	check(t, err)
	done := make(chan error, 1)
	go func() { done <- (direct.Runner{Store: store, Executor: executor}).Run(ctx) }()
	t.Cleanup(func() { cancel(); check(t, <-done) })
	eventually(t, func() bool { nodes, err := store.Nodes(ctx); return err == nil && len(nodes) == 1 })
	req := request("local", "standalone", implementation.id, implementation.capability)
	service := &coordinator.Service{Store: store, Policy: coordinator.ACL{{Subject: "local", Origin: req.Origin, Target: req.Target, Workspace: req.Workspace}}}
	bound := coordinator.BoundClient{Service: service, Principal: p.Principal{ID: "local", Role: "frontend"}}
	task, err := bound.Submit(ctx, req)
	check(t, err)
	eventually(t, func() bool { got, err := bound.Get(ctx, task.ID); return err == nil && got.State == p.Succeeded })
	if implementation.calls.Load() != 1 {
		t.Fatal("unregistered platform name required core changes")
	}
}

func repositoryContract(t *testing.T, newStore func(*testing.T) *sqlstore.Store) {
	t.Run("ProviderBudgetCannotBeOmitted", func(t *testing.T) {
		s := newStore(t)
		n := descriptor("alpha")
		n.Pools[0].Capacity = 1
		n.Providers[0].Capabilities[0].Resources = []p.Resource{{ID: "test-account", Units: 1}}
		var err error
		n, err = s.Register(t.Context(), n)
		check(t, err)
		who := p.Principal{ID: "frontend-a", Role: "frontend"}
		r := request("frontend-a", "alpha", "compute", "test.compute.v1")
		first, err := s.Submit(t.Context(), who, r)
		check(t, err)
		claimed, err := s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if claimed == nil || claimed.ID != first.ID {
			t.Fatal("first claim failed")
		}
		r.RequestID = p.ID()
		r.Workspace = "secondary"
		_, err = s.Submit(t.Context(), who, r)
		check(t, err)
		blocked, err := s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if blocked != nil {
			t.Fatal("omitted account budget bypassed the provider requirement")
		}
	})
	t.Run("AtomicClaimsFIFOAndUnknownProtection", func(t *testing.T) {
		s := newStore(t)
		n, err := s.Register(t.Context(), descriptor("alpha"))
		check(t, err)
		who := p.Principal{ID: "frontend-a", Role: "frontend"}
		r := request("frontend-a", "alpha", "compute", "test.compute.v1")
		r.Session = "shared"
		first, err := s.Submit(t.Context(), who, r)
		check(t, err)
		r.RequestID = p.ID()
		r.Workspace = "alias"
		second, err := s.Submit(t.Context(), who, r)
		check(t, err)
		var claimed atomic.Int64
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				task, err := s.Claim(t.Context(), n.ID, n.Epoch)
				if err != nil {
					t.Error(err)
					return
				}
				if task != nil {
					claimed.Add(1)
					if task.ID != first.ID {
						t.Error("session FIFO violated")
					}
				}
			})
		}
		wg.Wait()
		if claimed.Load() != 1 {
			t.Fatalf("claimed %d times", claimed.Load())
		}
		check(t, s.Record(t.Context(), n.ID, n.Epoch, p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 1, State: p.Unknown, Result: &p.Result{ErrorCode: "test_unknown"}}))
		task, err := s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if task != nil {
			t.Fatal("unknown execution released claims")
		}
		event := p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 2, State: p.Succeeded, Result: &p.Result{Output: json.RawMessage(`{}`)}}
		check(t, s.Record(t.Context(), n.ID, n.Epoch, event))
		check(t, s.Record(t.Context(), n.ID, n.Epoch, event))
		event.Result = &p.Result{ErrorCode: "different"}
		if !errors.Is(s.Record(t.Context(), n.ID, n.Epoch, event), p.ErrConflict) {
			t.Fatal("event equivocation accepted")
		}
		task, err = s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if task == nil || task.ID != second.ID {
			t.Fatal("did not release after proven termination")
		}
	})
	t.Run("WorkspaceAliasesAndAllOrNothingBudgets", func(t *testing.T) {
		s := newStore(t)
		n, err := s.Register(t.Context(), descriptor("alpha"))
		check(t, err)
		who := p.Principal{ID: "frontend-a", Role: "frontend"}
		r := request("frontend-a", "alpha", "compute", "test.compute.v1")
		r.Resources = []p.Resource{{ID: "test-account", Units: 2}}
		first, err := s.Submit(t.Context(), who, r)
		check(t, err)
		claimed, err := s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if claimed.ID != first.ID {
			t.Fatal("wrong task")
		}
		r.RequestID = p.ID()
		r.Workspace = "alias"
		_, err = s.Submit(t.Context(), who, r)
		check(t, err)
		r.RequestID = p.ID()
		r.Workspace = "secondary"
		r.Resources = []p.Resource{{ID: "test-account", Units: 1}}
		_, err = s.Submit(t.Context(), who, r)
		check(t, err)
		blocked, err := s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if blocked != nil {
			t.Fatal("alias/account resource double booked")
		}
		check(t, s.Record(t.Context(), n.ID, n.Epoch, p.Event{TaskID: first.ID, Attempt: first.Attempt, Sequence: 1, State: p.Failed, Result: &p.Result{ErrorCode: "test"}}))
		next, err := s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if next == nil {
			t.Fatal("claims not released")
		}
	})
	t.Run("EpochAndJournalReplacement", func(t *testing.T) {
		s := newStore(t)
		n, err := s.Register(t.Context(), descriptor("alpha"))
		check(t, err)
		task, err := s.Submit(t.Context(), p.Principal{ID: "frontend-a", Role: "frontend"}, request("frontend-a", "alpha", "compute", "test.compute.v1"))
		check(t, err)
		_, err = s.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		next := n
		next.Incarnation = p.ID()
		next, err = s.Register(t.Context(), next)
		check(t, err)
		if !errors.Is(s.Heartbeat(t.Context(), n.ID, n.Epoch), p.ErrStale) {
			t.Fatal("stale connection retained authority")
		}
		got, err := s.Get(t.Context(), task.ID)
		check(t, err)
		if got.State != p.Unknown {
			t.Fatal("lost journal caused automatic retry")
		}
		pending, err := s.Assignments(t.Context(), n.ID, next.Epoch)
		check(t, err)
		if len(pending) != 0 {
			t.Fatal("lost execution redispatched")
		}
	})
}
func TestSQLiteRepositoryContract(t *testing.T) { repositoryContract(t, localStore) }
func TestPostgreSQLRepositoryContract(t *testing.T) {
	repositoryContract(t, postgresStore)
}
func postgresStore(t *testing.T) *sqlstore.Store {
	t.Helper()
	db := postgresDB(t)
	store, err := sqlstore.New(t.Context(), db)
	check(t, err)
	return store
}
func postgresDB(t *testing.T) *sql.DB {
	t.Helper()
	path := os.Getenv("HB_TEST_POSTGRES_DSN_FILE")
	if path == "" {
		t.Skip("set private HB_TEST_POSTGRES_DSN_FILE to run isolated PostgreSQL contract tests")
	}
	raw, err := os.ReadFile(path)
	check(t, err)
	u, err := url.Parse(strings.TrimSpace(string(raw)))
	check(t, err)
	admin, err := drivers.PostgreSQL(t.Context(), u.String())
	check(t, err)
	schema := "hb_test_" + strings.ToLower(p.ID())
	_, err = admin.ExecContext(t.Context(), "CREATE SCHEMA "+schema)
	check(t, err)
	copyURL := *u
	q := copyURL.Query()
	q.Set("search_path", schema)
	copyURL.RawQuery = q.Encode()
	db, err := drivers.PostgreSQL(t.Context(), copyURL.String())
	check(t, err)
	t.Cleanup(func() {
		db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE")
		if err != nil {
			state := ""
			var coded interface{ SQLState() string }
			if errors.As(err, &coded) {
				state = coded.SQLState()
			}
			t.Errorf("isolated schema cleanup failed: deadline=%t sqlstate=%s", errors.Is(err, context.DeadlineExceeded), state)
		}
		admin.Close()
	})
	return db
}
func TestPostgreSQLClusterEndToEnd(t *testing.T) {
	e := clusterStore(t, nil, postgresStore(t))
	for _, f := range []string{"frontend-a", "frontend-b"} {
		for _, target := range []string{"alpha", "beta"} {
			for _, kind := range []string{"compute", "agent"} {
				task, err := e.clients[f].Submit(t.Context(), request(f, target, kind, "test."+kind+".v1"))
				check(t, err)
				if terminal(t, e.clients[f], task.ID).State != p.Succeeded {
					t.Fatal("PostgreSQL cluster task failed")
				}
			}
		}
	}
	for _, f := range []string{"frontend-a", "frontend-b"} {
		deliveries, err := e.clients[f].Deliveries(t.Context())
		check(t, err)
		if len(deliveries) != 4 {
			t.Fatal("PostgreSQL outbox lost results")
		}
	}
}

func TestNodeRestartKeepsReceiptAndDoesNotReplay(t *testing.T) {
	ctx := t.Context()
	db := localDB(t)
	journal, err := node.NewJournal(ctx, db)
	check(t, err)
	registry := registry.New()
	implementation := &provider{id: "compute", capability: "test.compute.v1", kind: "compute"}
	check(t, registry.Register(implementation))
	path := t.TempDir()
	executor, err := node.NewExecutor(ctx, "alpha", 1, registry, journal, []node.LocalWorkspace{{ID: "primary", Path: path, Resource: "tree"}}, nil, nil)
	check(t, err)
	task := p.Task{ID: p.ID(), Attempt: p.ID(), Request: request("frontend-a", "alpha", "compute", "test.compute.v1"), State: p.Dispatching, Claims: []p.Resource{{ID: "hb:workspace:" + p.Key("tree"), Units: 1}, {ID: "hb:node:" + p.Key("alpha"), Units: 1}}}
	_, err = journal.Accept(ctx, task)
	check(t, err)
	check(t, journal.Append(ctx, task.ID, p.Running, nil))
	// Recover models a process restart after the previous process is stopped.
	check(t, journal.Recover(ctx))
	check(t, executor.Start(ctx, task))
	if implementation.calls.Load() != 0 {
		t.Fatal("replayed an unproven execution")
	}
	events, err := journal.Events(ctx)
	check(t, err)
	if events[len(events)-1].State != p.Unknown {
		t.Fatal("restart did not retain unknown")
	}
}

func TestProtocolScopeAndUnauthorizedTargets(t *testing.T) {
	e := cluster(t, nil)
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	r.Origin.Actor = "different-user"
	_, err := e.clients["frontend-a"].Submit(t.Context(), r)
	if !errors.Is(err, p.ErrForbidden) {
		t.Fatal("actor scope was not enforced")
	}
	r = request("frontend-a", "alpha", "missing-provider", "future-capability.v1")
	_, err = e.clients["frontend-a"].Submit(t.Context(), r)
	if !errors.Is(err, p.ErrForbidden) {
		t.Fatal("ungranted future capability was authorized")
	}
	r = request("frontend-a", "alpha", "compute", "test.compute.v1")
	r.Version = "hb.v999"
	_, err = e.clients["frontend-a"].Submit(t.Context(), r)
	if !errors.Is(err, p.ErrInvalid) {
		t.Fatal("unsupported protocol silently accepted")
	}
}

func TestReconnectKeepsRunningInvocationAndEventReceipts(t *testing.T) {
	started := make(chan struct{})
	block := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(ctx context.Context, _ port.Invocation) (p.Result, error) {
		close(started)
		<-ctx.Done()
		return p.Result{}, ctx.Err()
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": block})
	task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
	check(t, err)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("not started")
	}
	nodes, err := e.store.Nodes(t.Context())
	check(t, err)
	var epoch int64
	for _, n := range nodes {
		if n.ID == "alpha" {
			epoch = n.Epoch
		}
	}
	e.hub.Disconnect("alpha")
	eventually(t, func() bool {
		nodes, err := e.store.Nodes(t.Context())
		if err != nil {
			return false
		}
		for _, n := range nodes {
			if n.ID == "alpha" && n.Epoch > epoch {
				return true
			}
		}
		return false
	})
	if block.calls.Load() != 1 {
		t.Fatal("reconnect replayed native execution")
	}
	_, err = e.clients["frontend-a"].Control(t.Context(), task.ID, p.Control{ID: p.ID(), Kind: "cancel"})
	check(t, err)
	if terminal(t, e.clients["frontend-a"], task.ID).State != p.Cancelled {
		t.Fatal("control failed after reconnect")
	}
	events, err := e.clients["frontend-a"].Events(t.Context(), task.ID, 0)
	check(t, err)
	if len(events) != 3 {
		t.Fatalf("lost or duplicate persisted events: %d", len(events))
	}
}

func TestCancelBeforeAssignmentCreatesDurableTombstone(t *testing.T) {
	ctx := t.Context()
	journal, err := node.NewJournal(ctx, localDB(t))
	check(t, err)
	providers := registry.New()
	implementation := &provider{id: "compute", capability: "test.compute.v1", kind: "compute"}
	check(t, providers.Register(implementation))
	executor, err := node.NewExecutor(ctx, "alpha", 1, providers, journal, []node.LocalWorkspace{{ID: "primary", Path: t.TempDir(), Resource: "tree"}}, nil, nil)
	check(t, err)
	task := p.Task{ID: p.ID(), Attempt: p.ID(), Request: request("frontend-a", "alpha", "compute", "test.compute.v1"), State: p.Dispatching, Claims: []p.Resource{{ID: "hb:workspace:" + p.Key("tree"), Units: 1}, {ID: "hb:node:" + p.Key("alpha"), Units: 1}}}
	control := p.Control{ID: p.ID(), Kind: "cancel"}
	receipt, err := executor.Control(ctx, task, control)
	check(t, err)
	if receipt.Status != "submitted" {
		t.Fatal("prestart control was not persisted")
	}
	check(t, executor.Start(ctx, task))
	if implementation.calls.Load() != 0 {
		t.Fatal("late assignment started a cancelled task")
	}
	repeated, err := executor.Control(ctx, task, control)
	check(t, err)
	if p.Fingerprint(repeated) != p.Fingerprint(receipt) {
		t.Fatal("control retry changed receipt")
	}
}

func TestSessionWorkspaceCannotBeRebound(t *testing.T) {
	store := localStore(t)
	n, err := store.Register(t.Context(), descriptor("alpha"))
	check(t, err)
	req := request("frontend-a", n.ID, "compute", "test.compute.v1")
	req.Session = "shared"
	who := p.Principal{ID: "frontend-a", Role: "frontend"}
	_, err = store.Submit(t.Context(), who, req)
	check(t, err)
	req.RequestID = p.ID()
	req.Workspace = "secondary"
	_, err = store.Submit(t.Context(), who, req)
	if !errors.Is(err, p.ErrConflict) {
		t.Fatal("session silently moved to a different workspace")
	}
}

func TestProviderPanicRetainsUnknownClaims(t *testing.T) {
	e := cluster(t, map[string]*provider{"alpha/agent": {id: "agent", capability: "test.agent.v1", kind: "agent", run: func(context.Context, port.Invocation) (p.Result, error) { panic("synthetic test panic") }}})
	task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
	check(t, err)
	eventually(t, func() bool {
		got, err := e.clients["frontend-a"].Get(t.Context(), task.ID)
		return err == nil && got.State == p.Unknown
	})
	next, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "compute", "test.compute.v1"))
	check(t, err)
	time.Sleep(250 * time.Millisecond)
	got, err := e.clients["frontend-a"].Get(t.Context(), next.ID)
	check(t, err)
	if got.State != p.Queued {
		t.Fatal("panic allowed overlapping workspace execution")
	}
}

func TestLocalStorageRestartPreservesResultsAndDeduplication(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "control.sqlite")
	db, err := drivers.SQLite(ctx, path)
	check(t, err)
	store, err := sqlstore.New(ctx, db)
	check(t, err)
	n, err := store.Register(ctx, descriptor("alpha"))
	check(t, err)
	req := request("frontend-a", "alpha", "compute", "test.compute.v1")
	who := p.Principal{ID: "frontend-a", Role: "frontend"}
	task, err := store.Submit(ctx, who, req)
	check(t, err)
	_, err = store.Claim(ctx, n.ID, n.Epoch)
	check(t, err)
	check(t, store.Record(ctx, n.ID, n.Epoch, p.Event{TaskID: task.ID, Attempt: task.Attempt, Sequence: 1, State: p.Running}))
	check(t, store.Record(ctx, n.ID, n.Epoch, p.Event{TaskID: task.ID, Attempt: task.Attempt, Sequence: 2, State: p.Succeeded, Result: &p.Result{Output: json.RawMessage(`{"durable":true}`)}}))
	check(t, db.Close())
	db, err = drivers.SQLite(ctx, path)
	check(t, err)
	defer db.Close()
	store, err = sqlstore.New(ctx, db)
	check(t, err)
	repeated, err := store.Submit(ctx, who, req)
	check(t, err)
	if repeated.ID != task.ID || repeated.State != p.Succeeded {
		t.Fatal("restart forgot a completed request")
	}
	deliveries, err := store.Deliveries(ctx, "frontend-a")
	check(t, err)
	if len(deliveries) != 1 {
		t.Fatal("restart lost durable outbox")
	}
}

func TestBusyQueuePagesDoNotStarveIndependentWorkspace(t *testing.T) {
	store := localStore(t)
	n, err := store.Register(t.Context(), descriptor("alpha"))
	check(t, err)
	who := p.Principal{ID: "frontend-a", Role: "frontend"}
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	_, err = store.Submit(t.Context(), who, r)
	check(t, err)
	_, err = store.Claim(t.Context(), n.ID, n.Epoch)
	check(t, err)
	for range 129 {
		r.RequestID = p.ID()
		_, err = store.Submit(t.Context(), who, r)
		check(t, err)
	}
	r.RequestID = p.ID()
	r.Workspace = "secondary"
	independent, err := store.Submit(t.Context(), who, r)
	check(t, err)
	var got *p.Task
	for range 3 {
		got, err = store.Claim(t.Context(), n.ID, n.Epoch)
		check(t, err)
		if got != nil {
			break
		}
	}
	if got == nil || got.ID != independent.ID {
		t.Fatal("busy workspace queue starved another workspace")
	}
}

func TestProviderErrorIsNotProofOfTermination(t *testing.T) {
	e := cluster(t, map[string]*provider{"alpha/agent": {id: "agent", capability: "test.agent.v1", kind: "agent", run: func(context.Context, port.Invocation) (p.Result, error) {
		return p.Result{}, errors.New("synthetic native transport failure")
	}}})
	req := request("frontend-a", "alpha", "agent", "test.agent.v1")
	task, err := e.clients["frontend-a"].Submit(t.Context(), req)
	check(t, err)
	eventually(t, func() bool {
		got, err := e.clients["frontend-a"].Get(t.Context(), task.ID)
		return err == nil && got.State == p.Unknown
	})
	repeated, err := e.clients["frontend-a"].Submit(t.Context(), req)
	check(t, err)
	if repeated.ID != task.ID || repeated.State != p.Unknown {
		t.Fatal("uncertain provider error was retried")
	}
	next, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "compute", "test.compute.v1"))
	check(t, err)
	time.Sleep(200 * time.Millisecond)
	got, err := e.clients["frontend-a"].Get(t.Context(), next.ID)
	check(t, err)
	if got.State != p.Queued {
		t.Fatal("uncertain native failure released workspace")
	}
}

type sinkFunc func(context.Context, p.Delivery) error

func (f sinkFunc) Deliver(ctx context.Context, d p.Delivery) error { return f(ctx, d) }
func TestFrontendDeliveryRetryDoesNotExecuteAgain(t *testing.T) {
	e := cluster(t, nil)
	task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "compute", "test.compute.v1"))
	check(t, err)
	terminal(t, e.clients["frontend-a"], task.ID)
	router := delivery.New()
	var calls atomic.Int64
	var deliveryID string
	check(t, router.Register("frontend-a", sinkFunc(func(_ context.Context, d p.Delivery) error {
		if d.TaskID != task.ID {
			t.Fatal("wrong task routed")
		}
		if deliveryID != "" && deliveryID != d.ID {
			t.Fatal("delivery retry changed idempotency key")
		}
		deliveryID = d.ID
		if calls.Add(1) == 1 {
			return errors.New("synthetic platform outage")
		}
		return nil
	})))
	worker := delivery.Worker{Queue: e.clients["frontend-a"], Sink: router}
	if _, err := worker.Once(t.Context()); err == nil {
		t.Fatal("delivery failure was acknowledged")
	}
	count, err := worker.Once(t.Context())
	check(t, err)
	if count != 1 || e.providers["alpha/compute"].calls.Load() != 1 {
		t.Fatal("delivery retry reran provider")
	}
	remaining, err := e.clients["frontend-a"].Deliveries(t.Context())
	check(t, err)
	if len(remaining) != 0 {
		t.Fatal("successful delivery was not acknowledged")
	}
}

func TestHeartbeatKeepsIdleNodeGeneration(t *testing.T) {
	e := cluster(t, nil)
	before, err := e.store.Nodes(t.Context())
	check(t, err)
	initial := before[0]
	eventually(t, func() bool {
		nodes, err := e.store.Nodes(t.Context())
		if err != nil {
			return false
		}
		for _, n := range nodes {
			if n.ID == initial.ID && n.Seen.After(initial.Seen.Add(time.Second)) {
				return true
			}
		}
		return false
	})
	time.Sleep(300 * time.Millisecond)
	after, err := e.store.Nodes(t.Context())
	check(t, err)
	for _, n := range after {
		if n.ID == initial.ID && n.Epoch != initial.Epoch {
			t.Fatal("heartbeat caused an unnecessary reconnect")
		}
	}
}

func TestFutureSchemaFailsWithoutMutatingControlTables(t *testing.T) {
	db := localDB(t)
	_, err := db.ExecContext(t.Context(), "CREATE TABLE hb_schema(version INTEGER PRIMARY KEY); INSERT INTO hb_schema VALUES(99)")
	check(t, err)
	_, err = sqlstore.New(t.Context(), db)
	if !errors.Is(err, p.ErrUnsupported) {
		t.Fatal("future schema was silently downgraded")
	}
	var count int
	check(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='hb_nodes'").Scan(&count))
	if count != 0 {
		t.Fatal("failed migration mutated control tables")
	}
}
