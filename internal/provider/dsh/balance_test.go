package dsh

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type balanceRead func(context.Context) p.AccountBalance

func (f balanceRead) ReadBalance(ctx context.Context) p.AccountBalance { return f(ctx) }

func TestDSHBalanceQueryIsIndependentReadAndRejectsForeignInstance(t *testing.T) {
	d := provider(t, "worker-success")
	if d.balance == nil {
		t.Fatal("DSH official account not wired")
	}
	in := invocation()
	op := p.AgentOperation{Version: p.AgentVersion, ID: "balance-query", Origin: in.Task.Request.Origin, Target: p.Target{Node: "synthetic-node", Provider: d.config.ID, Capability: Capability}, Workspace: "workspace", Session: in.Task.Request.Session, Action: "usage", Arguments: json.RawMessage(`{}`)}
	before, _ := json.Marshal(d.journal)
	started, release := make(chan struct{}), make(chan struct{})
	d.balance = balanceRead(func(ctx context.Context) p.AccountBalance {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return p.AccountBalance{Provider: "deepseek", Status: "unavailable", CheckedAt: time.Now()}
	})
	done := make(chan error, 1)
	go func() {
		_, err := d.Manage(t.Context(), op, in.Workspace)
		done <- err
	}()
	<-started
	statusDone := make(chan error, 1)
	go func() {
		status := op
		status.Action = "status"
		_, err := d.Manage(t.Context(), status, in.Workspace)
		statusDone <- err
	}()
	select {
	case err := <-statusDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("balance blocked DSH controls")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(d.journal)
	if string(before) != string(after) {
		t.Fatal("balance modified native journal")
	}
	op.Target.Provider = "other-instance"
	if _, err := d.Manage(t.Context(), op, in.Workspace); err != p.ErrForbidden {
		t.Fatal("foreign provider queried credentials")
	}
}
