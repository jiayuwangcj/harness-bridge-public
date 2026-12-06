package node

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// Recovery is a management call: a new caller needs no native conversation and
// consumes no execution slot. Authority still comes from the complete original
// source, target, workspace and logical session, never possession of a task ID.
func (e *Executor) reconcileTask(ctx context.Context, op p.AgentOperation) (p.AgentResponse, error) {
	var args struct {
		Task string `json:"task"`
	}
	d := json.NewDecoder(bytes.NewReader(op.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF || args.Task == "" {
		return p.AgentResponse{}, p.ErrInvalid
	}
	t, err := e.Journal.Get(ctx, args.Task)
	if err != nil {
		return p.AgentResponse{}, err
	}
	r := t.Request
	if r.Origin != op.Origin || r.Target != op.Target || r.Workspace != op.Workspace || r.Session != op.Session {
		return p.AgentResponse{}, p.ErrForbidden
	}
	lock, _ := e.recovery.LoadOrStore(args.Task, &sync.Mutex{})
	lock.(*sync.Mutex).Lock()
	defer lock.(*sync.Mutex).Unlock()
	// Another authorized recovery may have committed while we waited.
	t, err = e.Journal.Get(ctx, args.Task)
	if err != nil {
		return p.AgentResponse{}, err
	}
	if !t.State.Terminal() {
		e.mu.Lock()
		active := e.jobs[t.ID] != nil
		e.mu.Unlock()
		if active {
			return p.AgentResponse{}, p.ErrConflict
		}
		in, provider, err := e.invocation(t)
		if err != nil {
			return p.AgentResponse{}, err
		}
		var out p.Outcome
		// Running is committed before Execute. An inactive accepted receipt (or
		// its explicit restart marker) proves that no provider call was admitted.
		beforeDispatch, err := e.Journal.BeforeDispatch(ctx, t.ID)
		if err != nil {
			return p.AgentResponse{}, err
		}
		if beforeDispatch {
			out = p.Outcome{State: p.Failed, Result: p.Result{ErrorCode: "native_not_dispatched"}}
		} else {
			reconciler, ok := provider.(port.Reconciler)
			if !ok {
				return p.AgentResponse{}, p.ErrUnsupported
			}
			out, err = safeReconcile(ctx, reconciler, in)
			if err != nil {
				return p.AgentResponse{}, err
			}
		}
		if !out.State.Terminal() || out.Result.Validate() != nil {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		e.captureArtifacts(ctx, t, in.Workspace, &out.Result)
		if err := e.Journal.Append(ctx, t.ID, out.State, &out.Result); err != nil {
			return p.AgentResponse{}, err
		}
		t.State, t.Result = out.State, &out.Result
	}
	// This proves local recording only. Hub event ingestion and delivery retain
	// their own acknowledgements; a lost management reply is safe to query again.
	raw, _ := json.Marshal(map[string]any{"task": t.ID, "state": t.State, "recorded": true, "message": "已核对并记录原执行结果；未重跑模型或工具。结果同步与投递由原队列继续处理。"})
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
}

func safeReconcile(ctx context.Context, r port.Reconciler, in port.Invocation) (out p.Outcome, err error) {
	defer func() {
		if recover() != nil {
			out = p.Outcome{}
			err = p.ErrUnavailable
		}
	}()
	return r.Reconcile(ctx, in)
}
