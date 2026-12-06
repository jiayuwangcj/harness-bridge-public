package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestBalanceReadRoutesToExactInstanceAndRejectsForeignOrigins(t *testing.T) {
	var queries atomic.Int64
	custom := map[string]*provider{}
	for node, amount := range map[string]string{"alpha": "12.34", "beta": "56.78"} {
		custom[node+"/agent"] = &provider{id: "agent", capability: "test.agent.v1", kind: "agent", manage: func(_ context.Context, op p.AgentOperation, path string) (p.AgentResponse, error) {
			queries.Add(1)
			if op.Action != "usage" || path == "" {
				return p.AgentResponse{}, p.ErrInvalid
			}
			yes := true
			b := p.AccountBalance{Provider: "synthetic-account", Status: "available", CheckedAt: time.Now(), IsAvailable: &yes, Balances: []p.BalanceInfo{{Currency: "CNY", Total: amount, Granted: "0.00", ToppedUp: amount}}}
			raw, _ := json.Marshal(map[string]any{"balance": b})
			return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
		}}
	}
	e := cluster(t, custom)
	for node, amount := range map[string]string{"alpha": "12.34", "beta": "56.78"} {
		r := request("frontend-a", node, "agent", "test.agent.v1")
		r.Session = "logical"
		acl := e.service.Policy.(coordinator.ACL)
		e.service.Policy = append(acl, coordinator.Grant{Subject: "frontend-a", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session})
		op := p.AgentOperation{Version: p.AgentVersion, ID: p.ID(), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "usage", Arguments: json.RawMessage(`{}`)}
		out, err := e.clients["frontend-a"].Manage(t.Context(), op, "")
		check(t, err)
		var value struct {
			Balance p.AccountBalance `json:"balance"`
		}
		if json.Unmarshal(out.Data, &value) != nil || value.Balance.Validate() != nil || value.Balance.Balances[0].Total != amount || custom[node+"/agent"].calls.Load() != 0 {
			t.Fatal("wrong account or model invoked")
		}
		before := queries.Load()
		for _, change := range []func(*p.AgentOperation){
			func(v *p.AgentOperation) { v.Origin.Actor = "foreign" },
			func(v *p.AgentOperation) { v.Origin.App = "foreign" },
			func(v *p.AgentOperation) { v.Origin.Thread = "foreign" },
			func(v *p.AgentOperation) { v.Origin.Tenant = "foreign" },
			func(v *p.AgentOperation) { v.Session = "foreign" },
		} {
			other := op
			change(&other)
			if _, err := e.clients["frontend-a"].Manage(t.Context(), other, ""); !errors.Is(err, p.ErrForbidden) {
				t.Fatal("foreign scope queried account", err)
			}
		}
		if _, err := e.clients["frontend-b"].Manage(t.Context(), op, ""); err == nil {
			t.Fatal("foreign frontend queried account", err)
		}
		if queries.Load() != before {
			t.Fatal("rejected request reached account reader")
		}
	}
}
