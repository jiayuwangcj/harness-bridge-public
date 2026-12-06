package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const balanceSnapshot = `{"provider":"deepseek","status":"available","checked_at":"2026-11-11T04:00:00Z","is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"12.34000001","granted_balance":"2.34","topped_up_balance":"10.00000001"},{"currency":"USD","total_balance":"0.00","granted_balance":"0.00","topped_up_balance":"0.00"}]}`

func TestBalanceCommandFooterAndReadFailure(t *testing.T) {
	value := map[string]json.RawMessage{"balance": json.RawMessage(balanceSnapshot), "usage": json.RawMessage(`{"inputTokens":9,"outputTokens":4}`)}
	text := renderUsage(value)
	if !strings.Contains(text, "CNY 12.34000001（赠送 2.34，充值 10.00000001）") || !strings.Contains(text, "USD 0.00") || !strings.Contains(text, "输入 9") || strings.Contains(text, "账户限额") {
		t.Fatal("incorrect account balance rendering", text)
	}
	raw, _ := json.Marshal(value)
	footer := quotaFooter(raw, time.Now())
	if !strings.Contains(footer, "CNY 12.34000001") || strings.Contains(footer, "赠送") || strings.Contains(footer, "%") {
		t.Fatal("money fabricated as token window")
	}
	for _, tc := range []struct{ raw, want string }{
		{strings.Replace(balanceSnapshot, `"is_available":true`, `"is_available":false`, 1), "余额不足"},
		{strings.Replace(balanceSnapshot, `12.34000001`, `unknown`, 1), "暂不可用"},
		{`{"provider":"deepseek","status":"unavailable","checked_at":"2026-11-11T04:00:00Z"}`, "暂不可用"},
	} {
		if got := balanceText(json.RawMessage(tc.raw), false, time.Now()); !strings.Contains(got, tc.want) {
			t.Fatal("incorrect balance failure/availability", got)
		}
	}
}

func TestBalanceSnapshotRecoveryDoesNotQueryOrReplayModel(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	task := usageTask(c)
	d := usageDelivery(task, "模型回复")
	cl := &managedClient{fakeClient: fakeClient{task: task}}
	queries := 0
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		queries++
		if op.Origin != task.Request.Origin || op.Target != task.Request.Target || op.Session != task.Request.Session || op.Workspace != task.Request.Workspace {
			t.Fatal("balance read escaped original scope")
		}
		if op.Action == "status" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"next_model":{"model":"synthetic-deepseek"}}`)}, nil
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"balance":` + balanceSnapshot + `}`)}, nil
	}
	var bodies, ids []string
	transport := func(_ context.Context, _, id string, _ bool, body string) error {
		bodies = append(bodies, body)
		ids = append(ids, id)
		if len(bodies) == 1 {
			return p.ErrUnavailable
		}
		return nil
	}
	f, err := Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Deliver(t.Context(), d); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("expected lost send response")
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	f, err = Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cl.manage = func(p.AgentOperation) (p.AgentResponse, error) {
		t.Fatal("delivery recovery refreshed money snapshot")
		return p.AgentResponse{}, p.ErrUnavailable
	}
	if err = f.Deliver(t.Context(), d); err != nil || queries != 2 || cl.submissions != 0 || len(bodies) != 2 || bodies[0] != bodies[1] || ids[0] != ids[1] || !strings.Contains(bodies[0], "12.34000001") {
		t.Fatal("balance recovery changed frozen delivery", err)
	}
	cl.task.Request.Origin.Actor = "different-authorized-actor"
	other := f.config.Routes[0]
	other.Origin = cl.task.Request.Origin
	f.config.Routes = append(f.config.Routes, other)
	d.Origin = cl.task.Request.Origin
	if err := f.Deliver(t.Context(), d); !errors.Is(err, p.ErrConflict) {
		t.Fatal("another origin reused balance snapshot", err)
	}
}
