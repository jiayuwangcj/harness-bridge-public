package claudecode

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type balanceRead func(context.Context) p.AccountBalance

func (f balanceRead) ReadBalance(ctx context.Context) p.AccountBalance { return f(ctx) }

func TestDeepSeekUsageDoesNotHoldControlsOrInvokeNativeAgent(t *testing.T) {
	s, c, in, counter := fixture(t, "success")
	if s.balance != nil {
		t.Fatal("unrelated endpoint acquired a balance reader")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	c.BaseURL = "https://api.deepseek.com/anthropic"
	raw, _ := json.Marshal(c)
	v, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	s = v.(*Provider)
	defer s.Close()
	if s.balance == nil {
		t.Fatal("official endpoint not wired")
	}
	before, _ := json.Marshal(s.journal)
	started, release := make(chan struct{}), make(chan struct{})
	s.balance = balanceRead(func(ctx context.Context) p.AccountBalance {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return p.AccountBalance{Provider: "deepseek", Status: "unavailable", CheckedAt: time.Now()}
	})
	done := make(chan error, 1)
	go func() {
		response, err := s.Manage(t.Context(), operation(in, "balance-query", "usage", map[string]any{}), in.Workspace)
		if err == nil && !strings.Contains(string(response.Data), `"balance"`) {
			err = p.ErrInvalid
		}
		done <- err
	}()
	<-started
	statusDone := make(chan error, 1)
	go func() {
		_, err := s.Manage(t.Context(), operation(in, "independent-status", "status", map[string]any{}), in.Workspace)
		statusDone <- err
	}()
	select {
	case err := <-statusDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("balance blocked controls")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(s.journal)
	if string(before) != string(after) || countCalls(counter) != 0 {
		t.Fatal("balance query changed sessions or ran model")
	}
	op := operation(in, "foreign-provider", "usage", map[string]any{})
	op.Target.Provider = "other-instance"
	if _, err := s.Manage(t.Context(), op, in.Workspace); err != p.ErrForbidden {
		t.Fatal("foreign execution credential accessible")
	}
	// Removing this provider's secret does not make status/recovery depend on
	// credentials; future balance reads report failure without zero fabrication.
	if err := os.Remove(c.KeyFile); err != nil {
		t.Fatal(err)
	}
}
