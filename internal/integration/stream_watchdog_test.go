package integration_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestPreviewCannotLeakIntoFailureOrDisableWatchdog(t *testing.T) {
	for _, mode := range []string{"error", "watchdog"} {
		t.Run(mode, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			worker := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
				if err := in.Observe(p.Result{OutputSource: "model", Phase: "running", Preview: &p.TextPreview{Text: "visible preview"}, Model: "actual-model"}); err != nil {
					return p.Result{}, err
				}
				if mode == "error" {
					return p.Result{}, errors.New("native stream lost")
				}
				<-release
				return p.Result{}, nil
			}}
			e := cluster(t, map[string]*provider{"alpha/agent": worker})
			e.executors["alpha"].Watchdog = node.WatchdogOptions{WarnAfterSeconds: 1, MaxRunSeconds: 2}
			task, err := e.clients["frontend-a"].Submit(t.Context(), request("frontend-a", "alpha", "agent", "test.agent.v1"))
			check(t, err)
			code := "provider_execution_uncertain"
			if mode == "watchdog" {
				code = "provider_watchdog_timeout"
			}
			eventually(t, func() bool {
				v, err := e.clients["frontend-a"].Get(t.Context(), task.ID)
				return err == nil && v.State == p.Unknown && v.Result != nil && v.Result.Preview == nil && v.Result.Model == "actual-model" && v.Result.ErrorCode == code
			})
			if worker.calls.Load() != 1 {
				t.Fatal("preview failure replayed native invocation")
			}
		})
	}
}
