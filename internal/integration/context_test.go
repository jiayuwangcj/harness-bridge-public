package integration_test

import (
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestHubRawContextExportImportScopedReceiverAndUnchangedRequest(t *testing.T) {
	var exports atomic.Int64
	var received atomic.Bool
	source := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", exportContext: func(_ context.Context, op p.AgentOperation, path string) (p.ContextSnapshot, error) {
		exports.Add(1)
		return p.ContextSnapshot{Version: p.ContextVersion, Workspace: op.Workspace, Path: path, Format: "synthetic", Records: []json.RawMessage{json.RawMessage(`{"role":"user","text":"original unfinished goal"}`), json.RawMessage(`{"role":"tool","text":"side effect already applied"}`)}}, nil
	}}
	dest := &provider{id: "agent", capability: "test.agent.v1", kind: "agent", contextReceive: true, run: func(_ context.Context, in port.Invocation) (p.Result, error) {
		if strings.Contains(in.Context, "original unfinished goal") && strings.Contains(in.Context, "side effect already applied") && len(in.Tools) == 1 && in.Tools[0].Definition().Name == "hb_context_read" && string(in.Task.Request.Input) == `{"text":"continue"}` && strings.Contains(in.Prompt("continue"), "hb_current_user_request") {
			received.Store(true)
		}
		return p.Result{Output: json.RawMessage(`{"text":"synthetic result"}`)}, nil
	}}
	e := cluster(t, map[string]*provider{"alpha/agent": source, "beta/agent": dest})
	front := e.clients["frontend-a"]
	acl := e.service.Policy.(coordinator.ACL)
	for _, n := range []string{"alpha", "beta"} {
		acl = append(acl, coordinator.Grant{Subject: "frontend-a", Origin: origin("frontend-a"), Target: p.Target{Node: n, Provider: "agent", Capability: "test.agent.v1"}, Workspace: "primary", Session: "logical"})
	}
	e.service.Policy = acl

	op := p.AgentOperation{Version: p.AgentVersion, ID: p.Key("numeric IDs are valid, including first digits"), Origin: origin("frontend-a"), Target: p.Target{Node: "alpha", Provider: "agent", Capability: "test.agent.v1"}, Workspace: "primary", Session: "logical", Action: "context", Arguments: json.RawMessage(`{"offset":0}`)}
	var page p.ContextPage
	for range 2 {
		result, err := front.Manage(t.Context(), op, "")
		check(t, err)
		check(t, json.Unmarshal(result.Data, &page))
	}
	if exports.Load() != 1 || !page.Complete {
		t.Fatal("snapshot was recaptured or incomplete")
	}
	destination := op
	destination.Target.Node = "beta"
	destination.Action = "context_import"
	destination.ID = p.Key("import")
	destination.Arguments, _ = json.Marshal(page)
	for range 2 {
		result, err := front.Manage(t.Context(), destination, "")
		check(t, err)
		var ack p.ContextPage
		check(t, json.Unmarshal(result.Data, &ack))
		if !ack.Complete || ack.Digest != page.Digest {
			t.Fatal("missing import proof")
		}
	}
	foreign := destination
	foreign.Origin.Actor = "foreign-actor"
	if _, err := front.Manage(t.Context(), foreign, ""); err == nil {
		t.Fatal("foreign archive accepted")
	}
	foreign = destination
	foreign.Target.Node = "alpha"
	if _, err := front.Manage(t.Context(), foreign, ""); err == nil {
		t.Fatal("unsupported receiver accepted")
	}
	if source.calls.Load() != 0 || dest.calls.Load() != 0 {
		t.Fatal("context operation executed a model")
	}
	r := request("frontend-a", "beta", "agent", "test.agent.v1")
	r.Session = "logical"
	r.WorkspacePath = e.executors["beta"].Node.Workspaces[0].Path
	r.Context = &p.ContextRef{ID: page.ID, Digest: page.Digest}
	r.Input = json.RawMessage(`{"text":"continue"}`)
	task, err := front.Submit(t.Context(), r)
	check(t, err)
	eventually(t, func() bool { task, err = front.Get(t.Context(), task.ID); return err == nil && task.State.Terminal() })
	if task.State != p.Succeeded || !received.Load() || p.Fingerprint(task.Request) != p.Fingerprint(r) {
		t.Fatal("context not bound or request mutated")
	}
	if dest.calls.Load() != 1 || source.calls.Load() != 0 {
		t.Fatal("inference replayed")
	}
}

func taskPageContract(t *testing.T, postgres bool) {
	db := localDB(t)
	if postgres {
		db = postgresDB(t)
	}
	// This pagination contract intentionally exceeds the default session backlog.
	store, err := sqlstore.New(t.Context(), db, sqlstore.QueueLimits{Session: 512})
	check(t, err)
	_, err = store.Register(t.Context(), descriptor("alpha"))
	check(t, err)
	who := p.Principal{ID: "frontend-a", Role: "frontend"}
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	r.Session = "paging-session"
	// Exceeds both the old 200-task listing and a single normal RPC response.
	body, _ := json.Marshal(map[string]string{"text": strings.Repeat("original\n", 900)})
	var ids []string
	for i := 0; i < 205; i++ {
		r.RequestID = p.ID()
		r.Input = body
		task, err := store.Submit(t.Context(), who, r)
		check(t, err)
		ids = append(ids, task.ID)
	}
	page, err := store.ListTaskPage(t.Context(), r, 0, 0)
	check(t, err)
	ceiling := page.Until
	r.RequestID = p.ID()
	late, err := store.Submit(t.Context(), who, r)
	check(t, err)
	seen := map[string]bool{}
	for {
		for _, task := range page.Tasks {
			if seen[task.ID] || task.ID == late.ID || string(task.Request.Input) != string(body) {
				t.Fatal("page replayed or rewrote source observations")
			}
			seen[task.ID] = true
		}
		if page.Complete {
			break
		}
		next, err := store.ListTaskPage(t.Context(), r, page.Next, page.Until)
		check(t, err)
		if next.Next <= page.Next || next.Until != ceiling {
			t.Fatal("unstable task page")
		}
		page = next
	}
	if len(seen) != len(ids) {
		t.Fatal("history task receipts truncated")
	}
	foreign := r
	foreign.Origin.Actor = "foreign"
	page, err = store.ListTaskPage(t.Context(), foreign, 0, 0)
	check(t, err)
	for !page.Complete {
		if len(page.Tasks) > 0 {
			t.Fatal("foreign task leaked")
		}
		page, err = store.ListTaskPage(t.Context(), foreign, page.Next, page.Until)
		check(t, err)
	}
	if len(page.Tasks) > 0 {
		t.Fatal("foreign task leaked")
	}
}
func TestSQLiteContextTaskPaging(t *testing.T)     { taskPageContract(t, false) }
func TestPostgreSQLContextTaskPaging(t *testing.T) { taskPageContract(t, true) }
