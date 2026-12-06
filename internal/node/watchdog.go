package node

import (
	"context"
	"log/slog"
	"sync"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type WatchdogOptions struct {
	WarnAfterSeconds int `json:"warn_after_seconds,omitempty"`
	MaxRunSeconds    int `json:"max_run_seconds,omitempty"`
}

func (o WatchdogOptions) Validate() error {
	if o.WarnAfterSeconds < 0 || o.WarnAfterSeconds > 86400 || o.MaxRunSeconds < 0 || o.MaxRunSeconds > 172800 {
		return p.ErrInvalid
	}
	if o.WarnAfterSeconds > 0 && o.MaxRunSeconds > 0 && o.MaxRunSeconds <= o.WarnAfterSeconds {
		return p.ErrInvalid
	}
	return nil
}

type executionWatch struct {
	mu            sync.Mutex
	last          time.Time
	result        p.Result
	silenceLogged bool
	expired       bool
}

func (e *Executor) appendExecution(ctx context.Context, t p.Task, state p.State, result *p.Result) error {
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	err := e.Journal.Append(bounded, t.ID, state, result)
	if err != nil {
		slog.Error("execution_journal_write_failed", "task", t.ID, "attempt", t.Attempt, "state", state, "code", "journal_write_failed")
	} else if result != nil && result.ErrorCode != "" {
		slog.Warn("execution_diagnostic", "task", t.ID, "attempt", t.Attempt, "state", state, "code", result.ErrorCode)
	}
	return err
}
func (e *Executor) watchExecution(j *job) (*executionWatch, func()) {
	w := &executionWatch{last: time.Now()}
	stop := make(chan struct{})
	finished := make(chan struct{})
	warn := time.Duration(e.Watchdog.WarnAfterSeconds) * time.Second
	if warn == 0 {
		warn = 2 * time.Minute
	}
	maximum := time.Duration(e.Watchdog.MaxRunSeconds) * time.Second
	if maximum == 0 {
		maximum = 25 * time.Hour
	}
	go func() {
		defer close(finished)
		ticker := time.NewTicker(min(warn, time.Second*30))
		defer ticker.Stop()
		deadline := time.NewTimer(maximum)
		defer deadline.Stop()
		for {
			select {
			case <-stop:
				return
			case <-deadline.C:
				w.mu.Lock()
				if w.result.Phase == "paused" {
					deadline.Reset(maximum)
					w.mu.Unlock()
					continue
				}
				w.expired = true
				result := w.result
				result.Output = nil
				result.Progress = ""
				result.Preview = nil
				result.OutputSource = "system"
				result.Phase = ""
				result.ErrorCode = "provider_watchdog_timeout"
				_ = e.appendExecution(e.lifetime, j.invoke.Task, p.Unknown, &result)
				w.mu.Unlock()
				j.cancel()
				return
			case <-ticker.C:
				w.mu.Lock()
				if !w.silenceLogged && w.result.Phase != "paused" && w.result.Phase != "authorization_required" && w.result.Phase != "authorization_remote" && time.Since(w.last) >= warn {
					w.silenceLogged = true
					slog.Debug("execution_no_observable_activity", "task", j.invoke.Task.ID, "attempt", j.invoke.Task.Attempt)
				}
				w.mu.Unlock()
			}
		}
	}()
	return w, func() { close(stop); <-finished }
}
