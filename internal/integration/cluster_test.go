package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestClusterSnapshotSQLite(t *testing.T)     { clusterSnapshotContract(t, localDB(t)) }
func TestClusterSnapshotPostgreSQL(t *testing.T) { clusterSnapshotContract(t, postgresDB(t)) }
func clusterSnapshotContract(t *testing.T, db *sql.DB) {
	ctx := t.Context()
	store, err := sqlstore.New(ctx, db)
	check(t, err)
	n1, err := store.Register(ctx, descriptor("node-one"))
	check(t, err)
	n2, err := store.Register(ctx, descriptor("node-two"))
	check(t, err)
	r := request("front-main", n1.ID, "compute", "test.compute.v1")
	r.Session = "management"
	r.Origin.Chat = "private-chat-marker"
	r.Origin.Actor = "private-actor-marker"
	r.Input = json.RawMessage(`{"text":"private-prompt-marker"}`)
	r.Resources = []p.Resource{{ID: "test-account", Units: 1}}
	root, err := store.Submit(ctx, p.Principal{ID: r.Origin.Frontend, Role: "frontend"}, r)
	check(t, err)
	claimed, err := store.Claim(ctx, n1.ID, n1.Epoch)
	check(t, err)
	if claimed == nil || claimed.ID != root.ID {
		t.Fatal("root not claimed")
	}
	root = *claimed
	other := request("front-other", n2.ID, "compute", "test.compute.v1")
	other.Resources = r.Resources
	done, err := store.Submit(ctx, p.Principal{ID: "front-other", Role: "frontend"}, other)
	check(t, err)
	_, err = store.Claim(ctx, n2.ID, n2.Epoch)
	check(t, err)
	check(t, store.Record(ctx, n2.ID, n2.Epoch, p.Event{TaskID: done.ID, Attempt: done.Attempt, Sequence: 1, State: p.Running}))
	check(t, store.Record(ctx, n2.ID, n2.Epoch, p.Event{TaskID: done.ID, Attempt: done.Attempt, Sequence: 2, State: p.Succeeded, Result: &p.Result{NativeSession: "private-native-marker", Output: json.RawMessage(`{"text":"private-result-marker"}`)}}))
	stale := n2
	stale.Seen = time.Now().Add(-time.Minute)
	raw, _ := json.Marshal(stale)
	_, err = db.ExecContext(ctx, "UPDATE hb_nodes SET data=$2,seen=$3 WHERE id=$1", n2.ID, string(raw), stale.Seen.Format(time.RFC3339Nano))
	check(t, err)
	service := &coordinator.Service{Store: store, ClusterEnabled: true, ClusterReadOrigins: []p.Origin{r.Origin}}
	tokens := coordinator.Tokens{{ID: "front-main", Role: "frontend", Token: strings.Repeat("m", 40)}, {ID: "front-other", Role: "frontend", Token: strings.Repeat("o", 40)}, {ID: n1.ID, Role: "node", Token: strings.Repeat("a", 40)}, {ID: n2.ID, Role: "node", Token: strings.Repeat("b", 40)}}
	server := httptest.NewServer((&httpapi.API{Service: service, Auth: tokens}).Handler())
	defer server.Close()
	main, err := client.New(server.URL, tokens[0].Token)
	check(t, err)
	op := p.ClusterOperation{Version: p.ClusterVersion, ID: "read-only-operation", Origin: r.Origin}
	snapshot, err := main.InspectCluster(ctx, op)
	check(t, err)
	if len(snapshot.Nodes) != 2 || !snapshot.Nodes[0].HeartbeatFresh || snapshot.Nodes[1].HeartbeatFresh || snapshot.Tasks[p.Dispatching] != 1 || snapshot.Tasks[p.Succeeded] != 1 || len(snapshot.Active) != 1 {
		t.Fatal("inaccurate cluster snapshot")
	}
	foundPool, foundBacklog := false, false
	for _, pool := range snapshot.Pools {
		if pool.ID == "test-account" {
			foundPool = true
			if pool.Used != 1 || pool.Capacity != 2 || len(pool.Claims) != 1 || pool.Claims[0].Task != root.ID {
				t.Fatal("planned claims reported as real allocation")
			}
		}
	}
	for _, f := range snapshot.Frontends {
		if f.ID == "front-other" {
			foundBacklog = f.PendingDeliveries == 1
		}
	}
	if !foundPool || !foundBacklog {
		t.Fatal("missing shared resource or foreign frontend backlog")
	}
	body, _ := json.Marshal(snapshot)
	for _, secret := range []string{"private-chat-marker", "private-actor-marker", "private-prompt-marker", "private-native-marker", "private-result-marker"} {
		if strings.Contains(string(body), secret) {
			t.Fatal("inspection exposed private conversation or native state")
		}
	}
	again, err := main.InspectCluster(ctx, op)
	check(t, err)
	if again.Revision != snapshot.Revision {
		t.Fatal("read allocated a revision")
	}
	peer, err := client.New(server.URL, tokens[2].Token)
	check(t, err)
	nodeOp := op
	nodeOp.Parent = root.ID
	nodeOp.Attempt = root.Attempt
	_, err = peer.InspectCluster(ctx, nodeOp)
	check(t, err)
	for name, mutate := range map[string]func(*p.Origin){"frontend": func(o *p.Origin) { o.Frontend = "other" }, "platform": func(o *p.Origin) { o.Platform = "other" }, "app": func(o *p.Origin) { o.App = "other" }, "tenant": func(o *p.Origin) { o.Tenant = "other" }, "kind": func(o *p.Origin) { o.Kind = "p2p" }, "chat": func(o *p.Origin) { o.Chat = "other" }, "thread": func(o *p.Origin) { o.Thread = "other" }, "actor": func(o *p.Origin) { o.Actor = "other" }} {
		t.Run(name, func(t *testing.T) {
			bad := op
			mutate(&bad.Origin)
			if _, err := main.InspectCluster(ctx, bad); !errors.Is(err, p.ErrForbidden) {
				t.Fatal("cross-origin cluster read accepted", err)
			}
		})
	}
	for _, bad := range []p.ClusterOperation{op, {Version: p.ClusterVersion, ID: "stale", Origin: r.Origin, Parent: root.ID, Attempt: "stale"}, {Version: p.ClusterVersion, ID: "foreign", Origin: r.Origin, Parent: done.ID, Attempt: done.Attempt}} {
		if _, err = peer.InspectCluster(ctx, bad); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("node escaped invocation proof", err)
		}
	}
	otherClient, err := client.New(server.URL, tokens[1].Token)
	check(t, err)
	if _, err = otherClient.InspectCluster(ctx, op); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("another credential claimed management origin", err)
	}
	directService := *service
	directService.ClusterEnabled = false
	if _, err = directService.InspectCluster(ctx, p.Principal{ID: "front-main", Role: "frontend"}, op); !errors.Is(err, p.ErrUnsupported) {
		t.Fatal("direct mode gained cluster feature", err)
	}
	check(t, store.Record(ctx, n1.ID, n1.Epoch, p.Event{TaskID: root.ID, Attempt: root.Attempt, Sequence: 1, State: p.Unknown}))
	if _, err = peer.InspectCluster(ctx, nodeOp); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("unknown old agent retained active proof", err)
	}
	freshReq := r
	freshReq.RequestID = "fresh-agent"
	freshReq.Session = "new-management"
	freshReq.Workspace = "secondary"
	fresh, err := store.Submit(ctx, p.Principal{ID: r.Origin.Frontend, Role: "frontend"}, freshReq)
	check(t, err)
	claimed, err = store.Claim(ctx, n1.ID, n1.Epoch)
	check(t, err)
	if claimed == nil || claimed.ID != fresh.ID {
		t.Fatal("fresh agent blocked by unrelated unknown workspace")
	}
	nodeOp.Parent = fresh.ID
	nodeOp.Attempt = fresh.Attempt
	snapshot, err = peer.InspectCluster(ctx, nodeOp)
	check(t, err)
	if snapshot.Tasks[p.Unknown] != 1 || snapshot.Tasks[p.Dispatching] != 1 {
		t.Fatal("fresh read changed unknown work")
	}
	// A delegated child must not inherit the management parent's privilege.
	childReq := request("front-main", n2.ID, "compute", "test.compute.v1")
	childReq.Origin = r.Origin
	childReq.Parent = fresh.ID
	childReq.Workspace = "secondary"
	child, err := store.Submit(ctx, p.Principal{ID: n1.ID, Role: "node"}, childReq)
	check(t, err)
	check(t, store.Heartbeat(ctx, n2.ID, n2.Epoch))
	claimed, err = store.Claim(ctx, n2.ID, n2.Epoch)
	check(t, err)
	if claimed == nil || claimed.ID != child.ID {
		t.Fatal("child not claimed")
	}
	childPeer, err := client.New(server.URL, tokens[3].Token)
	check(t, err)
	nodeOp.Parent = child.ID
	nodeOp.Attempt = child.Attempt
	if _, err = childPeer.InspectCluster(ctx, nodeOp); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("delegated child inherited cluster read", err)
	}
}

func TestClusterLostResponseAndDatabaseRestartAreSafeReadRecovery(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "control.sqlite")
	db, err := drivers.SQLite(ctx, path)
	check(t, err)
	store, err := sqlstore.New(ctx, db)
	check(t, err)
	_, err = store.Register(ctx, descriptor("node"))
	check(t, err)
	o := origin("front")
	service := &coordinator.Service{Store: store, ClusterEnabled: true, ClusterReadOrigins: []p.Origin{o}}
	auth := coordinator.Tokens{{ID: "front", Role: "frontend", Token: strings.Repeat("s", 40)}}
	handler := (&httpapi.API{Service: service, Auth: auth}).Handler()
	var requestMu sync.RWMutex
	var lose atomic.Bool
	lose.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestMu.RLock()
		defer requestMu.RUnlock()
		if lose.Swap(false) {
			capture := httptest.NewRecorder()
			handler.ServeHTTP(capture, r)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	c, err := client.New(server.URL, auth[0].Token)
	check(t, err)
	op := p.ClusterOperation{Version: p.ClusterVersion, ID: "same-read", Origin: o}
	if _, err = c.InspectCluster(ctx, op); err == nil {
		t.Fatal("lost response appeared successful")
	}
	c, err = client.New(server.URL, auth[0].Token)
	check(t, err)
	first, err := c.InspectCluster(ctx, op)
	check(t, err)
	check(t, db.Close())
	if _, err = c.InspectCluster(ctx, op); err == nil {
		t.Fatal("database failure fabricated healthy cluster")
	}
	db, err = drivers.SQLite(ctx, path)
	check(t, err)
	defer db.Close()
	store, err = sqlstore.New(ctx, db)
	check(t, err)
	requestMu.Lock()
	service.Store = store
	requestMu.Unlock()
	c, err = client.New(server.URL, auth[0].Token)
	check(t, err)
	restored, err := c.InspectCluster(ctx, op)
	check(t, err)
	if first.Revision != restored.Revision || len(restored.Active) != 0 || len(restored.Nodes) != 1 {
		t.Fatal("new caller repeated work or lost stored topology")
	}
	var count int
	check(t, db.QueryRowContext(context.Background(), "SELECT count(*) FROM hb_tasks").Scan(&count))
	if count != 0 {
		t.Fatal("inspection submitted engineering work")
	}
}

func TestClusterMalformedSnapshotDoesNotFabricateAnIdleCluster(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"version":"hb.cluster.v1"}`))
	}))
	defer server.Close()
	c, err := client.New(server.URL, strings.Repeat("x", 40))
	check(t, err)
	if _, err = c.InspectCluster(t.Context(), p.ClusterOperation{Version: p.ClusterVersion, ID: "malformed", Origin: origin("front")}); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("partial response claimed an empty cluster", err)
	}
}
