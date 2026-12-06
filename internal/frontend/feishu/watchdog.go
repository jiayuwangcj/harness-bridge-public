package feishu

import (
	"context"
	"encoding/json"
	"errors"

	"sync"
	"sync/atomic"
	"time"
)

var errOperationPanic = errors.New("operation_panic")

type operationAttemptKey struct{}
type operationAttempt struct {
	mu       sync.Mutex
	reported atomic.Bool
	ID       string
	In       Inbound
}

func operationBudget(name string) time.Duration {
	switch name {
	case "dialogue", "handoff", "artifacts", "plugins":
		return 3 * time.Minute
	case "groups", "group_panel", "group_setup":
		return 2 * time.Minute
	default:
		return 30 * time.Second
	}
}
func (f *Frontend) runOperation(parent context.Context, name string, once func(context.Context) error) (err error) {
	return f.runOperationWithin(parent, name, operationBudget(name), once)
}
func (f *Frontend) runOperationWithin(parent context.Context, name string, budget time.Duration, once func(context.Context) error) (err error) {
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	attempt := new(operationAttempt)
	ctx = context.WithValue(ctx, operationAttemptKey{}, attempt)
	f.diagnostics.begin(name)
	finished := make(chan struct{})
	go func() {
		select {
		case <-finished:
			return
		case <-ctx.Done():
			if parent.Err() != nil || !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return
			}
			a := attempt.snapshot()
			f.diagnostics.record(name+"_deadline", ctx.Err())
			if a.ID != "" && attempt.reported.CompareAndSwap(false, true) {
				cleanup, done := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
				defer done()
				if e := f.recordInputIssue(cleanup, name, a, ctx.Err()); e != nil {
					f.diagnostics.record("issue_record", e)
					attempt.reported.Store(false)
				}
			}
		}
	}()
	defer close(finished)
	defer func() {
		if recover() != nil {
			err = errOperationPanic
		}
		if err == nil && ctx.Err() != nil {
			err = ctx.Err()
		}
		f.diagnostics.end(name)
		// Record an independent warning, even after the failed operation's deadline.
		// The original request stays frozen; no execution or mutation is replayed here.
		if err != nil && parent.Err() == nil && attempt.ID != "" {
			cleanup, done := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
			defer done()
			if attempt.reported.CompareAndSwap(false, true) {
				if e := f.recordInputIssue(cleanup, name, attempt.snapshot(), err); e != nil {
					f.diagnostics.record("issue_record", e)
				}
			}
			err = &inputOperationError{err}
		}
	}()
	return once(ctx)
}
func (f *Frontend) recordInputIssue(ctx context.Context, stage string, a *operationAttempt, cause error) error {
	code := "operation_unavailable"
	if errors.Is(cause, errOperationPanic) {
		code = "operation_panic"
	}
	if errors.Is(cause, context.DeadlineExceeded) {
		code = "operation_timeout"
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var done bool
	if err = tx.QueryRowContext(ctx, "SELECT done FROM hb_feishu_ingress WHERE id=?", a.ID).Scan(&done); err != nil {
		return err
	}
	if done {
		return nil
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_ingress_issues(id,stage,code,failures,retry_after) VALUES(?,?,?,1,?) ON CONFLICT(id) DO UPDATE SET stage=excluded.stage,code=excluded.code,failures=hb_feishu_ingress_issues.failures+1,retry_after=excluded.retry_after", a.ID, stage, code, time.Now().Add(10*time.Second).UnixMilli())
	if err != nil {
		return err
	}
	text := "处理暂未完成（" + code + "）。已保留原请求与操作证据，正在按原操作编号核对；请勿重复提交。可以继续发送消息、查看状态或恢复检查。"
	if err = f.queueNotice(ctx, tx, "issue:"+a.ID, a.In, text, sourceWarning, noticeAction{Label: "查看任务", Command: "/ps"}, noticeAction{Label: "恢复检查", Command: "/recover"}); err != nil {
		return err
	}
	return tx.Commit()
}

type inputOperationError struct{ cause error }

func (e *inputOperationError) Error() string { return e.cause.Error() }
func (e *inputOperationError) Unwrap() error { return e.cause }
func (a *operationAttempt) snapshot() *operationAttempt {
	a.mu.Lock()
	defer a.mu.Unlock()
	return &operationAttempt{ID: a.ID, In: a.In}
}
func (a *operationAttempt) set(id string, in Inbound) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ID = id
	raw, _ := json.Marshal(in)
	_ = json.Unmarshal(raw, &a.In)
}
