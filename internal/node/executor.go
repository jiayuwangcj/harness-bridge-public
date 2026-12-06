package node

import (
	"context"
	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"github.com/jiayuwangcj/harness-bridge-public/internal/contextarchive"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

type LocalWorkspace struct {
	Recursive bool   `json:"recursive,omitempty"`
	ID        string `json:"id"`
	Path      string `json:"path"`
	Resource  string `json:"resource"`
}
type job struct {
	invoke   port.Invocation
	provider port.Provider
	cancel   context.CancelFunc
}
type Executor struct {
	Watchdog   WatchdogOptions
	Artifacts  *artifact.Store
	Archives   *contextarchive.Store
	Node       p.Node
	Providers  *registry.Providers
	Journal    *Journal
	Peers      port.TaskClient
	workspaces map[string]LocalWorkspace
	mu         sync.Mutex
	jobs       map[string]*job
	lifetime   context.Context
	workers    sync.WaitGroup
	recovery   sync.Map
}

func (e *Executor) Context() context.Context { return e.lifetime }
func NewExecutor(ctx context.Context, id string, slots int64, providers *registry.Providers, journal *Journal, workspaces []LocalWorkspace, pools []p.Pool, peers port.TaskClient) (*Executor, error) {
	e := &Executor{Providers: providers, Journal: journal, Peers: peers, workspaces: map[string]LocalWorkspace{}, jobs: map[string]*job{}, lifetime: ctx}
	e.Node = p.Node{Management: p.AgentVersion, ID: id, Incarnation: journal.Incarnation, Slots: slots, Providers: providers.Descriptors(), Pools: pools}
	paths := map[string]string{}
	for _, w := range workspaces {
		if !filepath.IsAbs(w.Path) {
			return nil, p.ErrInvalid
		}
		path, err := filepath.EvalSymlinks(w.Path)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(path)
		if err != nil || !info.IsDir() {
			return nil, p.ErrInvalid
		}
		if old, ok := paths[path]; ok && old != w.Resource {
			return nil, p.ErrConflict
		}
		paths[path] = w.Resource
		if _, ok := e.workspaces[w.ID]; ok {
			return nil, p.ErrConflict
		}
		w.Path = path
		e.workspaces[w.ID] = w
		e.Node.Workspaces = append(e.Node.Workspaces, p.Workspace{ID: w.ID, Resource: w.Resource, Path: w.Path, Recursive: w.Recursive})
	}
	if err := e.Node.Validate(); err != nil {
		return nil, err
	}
	if err := journal.Recover(ctx); err != nil {
		return nil, err
	}
	var err error
	e.Archives, err = contextarchive.Open(ctx, journal.db)
	if err != nil {
		return nil, err
	}
	return e, nil
}
func (e *Executor) invocation(t p.Task) (port.Invocation, port.Provider, error) {
	if t.ID == "" || t.Attempt == "" || t.Request.Target.Node != e.Node.ID {
		return port.Invocation{}, nil, p.ErrForbidden
	}
	w, err := e.resolveWorkspace(t.Request.Workspace, t.Request.WorkspacePath)
	if err != nil {
		return port.Invocation{}, nil, err
	}
	expected := append([]p.Resource{{ID: "hb:node:" + p.Key(e.Node.ID), Units: 1}}, e.Node.WorkspaceClaims(p.Workspace{ID: w.ID, Path: w.Path, Resource: w.Resource})...)
	if t.Request.Session != "" {
		expected = append(expected, p.Resource{ID: "hb:session:" + p.Key(e.Node.ID, t.Request.Target.Provider, t.Request.Session), Units: 1})
	}
	capability, ok := e.Node.Capability(t.Request.Target)
	if !ok {
		return port.Invocation{}, nil, p.ErrUnsupported
	}
	budget, err := p.Budget(e.Node, capability, t.Request.Resources)
	if err != nil {
		return port.Invocation{}, nil, err
	}
	expected = append(expected, budget...)
	sort.Slice(expected, func(i, j int) bool { return expected[i].ID < expected[j].ID })
	claims := append([]p.Resource(nil), t.Claims...)
	sort.Slice(claims, func(i, j int) bool { return claims[i].ID < claims[j].ID })
	if p.Fingerprint(expected) != p.Fingerprint(claims) {
		return port.Invocation{}, nil, p.ErrForbidden
	}
	provider, err := e.Providers.Resolve(t.Request.Target)
	if err != nil {
		return port.Invocation{}, nil, err
	}
	in := port.Invocation{Task: t, Workspace: w.Path, Peers: e.Peers}
	if e.Artifacts != nil {
		in.ResultInstructions = artifact.OutputInstructions
	}
	if t.Request.Context != nil {
		receiver, ok := provider.(port.ContextReceiver)
		if !ok || !receiver.SupportsContext() {
			return port.Invocation{}, nil, p.ErrUnsupported
		}
		intro, tool, err := e.Archives.Bind(e.lifetime, in)
		if err != nil {
			return port.Invocation{}, nil, err
		}
		in.Context = intro
		in.Tools = []port.Tool{tool}
	}
	return in, provider, nil
}
func (e *Executor) Start(ctx context.Context, t p.Task) error {
	if e.lifetime.Err() != nil {
		return p.ErrUnavailable
	}
	invoke, provider, err := e.invocation(t)
	if err != nil {
		return err
	}
	if t.State != p.Dispatching {
		return p.ErrConflict
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	capacities := map[string]int64{"hb:node:" + p.Key(e.Node.ID): e.Node.Slots}
	for _, w := range e.Node.Workspaces {
		capacities["hb:workspace:"+p.Key(w.Resource)] = 1
	}
	workspace, ok := e.Node.Workspace(t.Request.Workspace, t.Request.WorkspacePath)
	if !ok {
		return p.ErrForbidden
	}
	for _, claim := range e.Node.WorkspaceClaims(workspace) {
		capacities[claim.ID] = 1
	}
	for _, pool := range e.Node.Pools {
		capacities[pool.ID] = pool.Capacity
	}
	if t.Request.Session != "" {
		capacities["hb:session:"+p.Key(e.Node.ID, t.Request.Target.Provider, t.Request.Session)] = 1
	}
	fresh, err := e.Journal.acceptReserved(ctx, t, capacities, &e.Node)
	if err != nil || !fresh {
		return err
	}
	if int64(len(e.jobs)) >= e.Node.Slots {
		return e.Journal.Append(ctx, t.ID, p.Unknown, &p.Result{ErrorCode: "local_capacity_mismatch"})
	}
	runCtx, cancel := context.WithCancel(e.lifetime)
	j := &job{invoke: invoke, provider: provider, cancel: cancel}
	e.jobs[t.ID] = j
	e.workers.Add(1)
	go e.run(runCtx, j)
	return nil
}
func (e *Executor) run(ctx context.Context, j *job) {
	defer e.workers.Done()
	defer func() { j.cancel(); e.mu.Lock(); delete(e.jobs, j.invoke.Task.ID); e.mu.Unlock() }()
	defer func() {
		if recover() != nil {
			_ = e.appendExecution(e.lifetime, j.invoke.Task, p.Unknown, &p.Result{ErrorCode: "provider_panicked_requires_reconciliation"})
		}
	}()
	if err := e.appendExecution(e.lifetime, j.invoke.Task, p.Running, nil); err != nil {
		return
	}
	watch, stopWatch := e.watchExecution(j)
	defer func() { stopWatch() }()
	j.invoke.Activity = func() error {
		watch.mu.Lock()
		defer watch.mu.Unlock()
		if watch.expired {
			return context.Canceled
		}
		watch.last = time.Now()
		return nil
	}
	j.invoke.Observe = func(result p.Result) error {
		if err := result.Validate(); err != nil {
			return err
		}
		watch.mu.Lock()
		defer watch.mu.Unlock()
		if watch.expired {
			return context.Canceled
		}
		watch.last = time.Now()
		watch.result = result
		return e.appendExecution(e.lifetime, j.invoke.Task, p.Running, &result)
	}
	outcome, err := j.provider.Execute(ctx, j.invoke)
	state, result := outcome.State, outcome.Result
	if err != nil {
		state = p.Unknown
		watch.mu.Lock()
		result = watch.result
		result.Output = nil
		result.Progress = ""
		result.Preview = nil
		result.Phase = ""
		result.OutputSource = "system"
		result.ErrorCode = p.ExecutionCode(err)
		if watch.expired {
			result.ErrorCode = "provider_watchdog_timeout"
		}
		watch.mu.Unlock()
	}
	if !state.Terminal() && state != p.Unknown {
		state = p.Unknown
		result = p.Result{ErrorCode: "invalid_provider_outcome"}
	}
	if result.Validate() != nil {
		state = p.Unknown
		result = p.Result{ErrorCode: "invalid_provider_result"}
	}
	if state.Terminal() {
		e.captureArtifacts(context.WithoutCancel(e.lifetime), j.invoke.Task, j.invoke.Workspace, &result)
	}
	stopWatch()
	stopWatch = func() {}
	_ = e.appendExecution(e.lifetime, j.invoke.Task, state, &result)
}
func (e *Executor) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() { e.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (e *Executor) Control(ctx context.Context, t p.Task, c p.Control) (p.ControlReceipt, error) {
	invoke, provider, err := e.invocation(t)
	if err != nil {
		return p.ControlReceipt{}, err
	}
	capability, ok := e.Node.Capability(t.Request.Target)
	if !ok {
		return p.ControlReceipt{}, p.ErrUnsupported
	}
	allowed := false
	for _, kind := range capability.Controls {
		if kind == c.Kind {
			allowed = true
		}
	}
	if !allowed {
		return p.ControlReceipt{}, p.ErrUnsupported
	}
	e.mu.Lock()
	receipt, fresh, err := e.Journal.BeginControl(ctx, t, c)
	if err != nil {
		e.mu.Unlock()
		return receipt, err
	}
	if !fresh {
		e.mu.Unlock()
		if receipt.Status == "pending" {
			return receipt, p.ErrUnavailable
		}
		return receipt, nil
	}
	j := e.jobs[t.ID]
	if j == nil {
		receipt.Status = "unknown"
		receipt.ErrorCode = "native_activity_not_confirmed"
		if c.Kind == "cancel" && t.State == p.Dispatching {
			fresh, err := e.Journal.Accept(ctx, t)
			if err != nil {
				e.mu.Unlock()
				return receipt, err
			}
			if fresh {
				if err := e.Journal.Append(ctx, t.ID, p.Cancelled, &p.Result{ErrorCode: "cancelled_before_start"}); err != nil {
					e.mu.Unlock()
					return receipt, err
				}
				receipt.Status = "submitted"
				receipt.ErrorCode = ""
			}
		}
		err = e.Journal.FinishControl(ctx, receipt)
		e.mu.Unlock()
		return receipt, err
	}
	e.mu.Unlock()
	err = provider.Control(ctx, invoke, c)
	receipt.Status = "submitted"
	if err != nil {
		receipt.Status = "unknown"
		receipt.ErrorCode = "provider_control_uncertain"
	} else if c.Kind == "cancel" {
		j.cancel()
	}
	return receipt, e.Journal.FinishControl(ctx, receipt)
}
func (e *Executor) Events(ctx context.Context) ([]p.Event, error) { return e.Journal.Events(ctx) }
func (e *Executor) Ack(ctx context.Context, event p.Event) error  { return e.Journal.Ack(ctx, event) }

var _ port.Execution = (*Executor)(nil)
