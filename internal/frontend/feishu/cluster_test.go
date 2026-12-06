package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type clusterClient struct {
	fakeClient
	read func(context.Context, p.ClusterOperation) (p.ClusterSnapshot, error)
}

func (c *clusterClient) InspectCluster(ctx context.Context, op p.ClusterOperation) (p.ClusterSnapshot, error) {
	return c.read(ctx, op)
}

func TestClusterNaturalQueryUnboundAndReceiptRecoveryDoNotSubmitWork(t *testing.T) {
	c := dialogueConfig(t)
	c.ClusterStatus = true
	cl := &clusterClient{}
	queries, plans, sends := 0, 0, 0
	cl.read = func(ctx context.Context, op p.ClusterOperation) (p.ClusterSnapshot, error) {
		queries++
		if op.Origin != c.Routes[0].Origin || op.Parent != "" || op.Version != p.ClusterVersion || op.ID == "" {
			t.Fatal("unbound cluster authority")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded query")
		}
		return p.ClusterSnapshot{Version: p.ClusterVersion, TakenAt: time.Now(), Nodes: []p.ClusterNode{{ID: "node-one", HeartbeatFresh: true}, {ID: "node-two"}}, Tasks: map[p.State]int64{p.Unknown: 1}, Frontends: []p.ClusterFrontend{{ID: "another-bot", PendingDeliveries: 2}}}, nil
	}
	transport := func(_ context.Context, _, _ string, _ bool, raw string) error {
		sends++
		if !strings.Contains(raw, "node-two") || !strings.Contains(raw, "another-bot") || !strings.Contains(raw, "心跳超时") {
			t.Fatal("rendered only current session")
		}
		if sends == 1 {
			return p.ErrUnavailable
		}
		return nil
	}
	f, err := Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	f.planner = testPlanner(func(_ context.Context, in port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		found := false
		for _, tool := range in.Tools {
			found = found || tool.Name == "cluster"
		}
		if !found || !strings.Contains(string(in.Context), `"cluster_status_available":true`) {
			t.Fatal("missing cluster routing metadata")
		}
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "cluster"}}}, nil
	})
	if err = f.Accept(t.Context(), managementEvent(t, "whole-cluster", "查看整个 HB 集群的状态")); err != nil {
		t.Fatal(err)
	}
	if err = f.DialogueOnce(t.Context()); err != nil || queries != 1 {
		t.Fatal(err, queries)
	}
	if err = f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		t.Fatal("receipt replayed planning")
		return port.DialoguePlan{}, nil
	})
	if err = f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.SubmitOnce(t.Context()); err != nil || queries != 1 || plans != 1 || cl.submissions != 0 {
		t.Fatal("cluster inspection entered engineering queue", err)
	}
}

func TestClusterUnavailableQueryCanBeRecoveredByFreshMessageAndDisabledCatalogRejectsIt(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.ClusterStatus = true
	cl := &clusterClient{}
	calls := 0
	cl.read = func(context.Context, p.ClusterOperation) (p.ClusterSnapshot, error) {
		calls++
		if calls == 1 {
			return p.ClusterSnapshot{}, p.ErrUnavailable
		}
		return p.ClusterSnapshot{Version: p.ClusterVersion}, nil
	}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, id := range []string{"failed-read", "fresh-read"} {
		if err = f.Accept(t.Context(), event(t, id, "/cluster")); err != nil {
			t.Fatal(err)
		}
		if err = f.ControlOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 || cl.submissions != 0 {
		t.Fatal("fresh management read could not recover independently")
	}
	f.config.ClusterStatus = false
	in, err := f.Normalize(event(t, "disabled", "查看集群"))
	if err != nil {
		t.Fatal(err)
	}
	input := f.dialoguePlanningInput(t.Context(), "disabled", in)
	for _, tool := range input.Tools {
		if tool.Name == "cluster" {
			t.Fatal("ordinary bot offered cluster privilege")
		}
	}
	if validPlanningTools(port.DialoguePlan{Calls: []port.DialogueCall{{Name: "cluster"}}}, input.Tools) {
		t.Fatal("accepted unoffered cluster read")
	}
}

func TestDefaultTargetBindsDedicatedWorkspaceAndExplicitChoiceSurvivesRestart(t *testing.T) {
	c := dialogueConfig(t)
	r := &c.Routes[0]
	r.DefaultTarget = "laptop"
	r.Targets[0].Binding = &p.WorkspaceBinding{Workspace: "bridge-project", Path: "/allowed/bridge-project"}
	raw, _ := json.Marshal(c)
	if _, err := Parse(raw); err != nil {
		t.Fatal(err)
	}
	cl := &fakeClient{}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	in, err := f.Normalize(event(t, "manage", "检查服务配置"))
	if err != nil {
		t.Fatal(err)
	}
	if in.Request.Target != r.Targets[0].Target || in.Request.WorkspacePath != r.Targets[0].Binding.Path || in.Request.Workspace != "bridge-project" || in.Request.Session != p.WorkspaceSession(p.ChoiceSession(r.Session, r.Targets[0].Target), "bridge-project") {
		t.Fatal("default target did not resolve whitelist binding")
	}
	if err = f.Accept(t.Context(), event(t, "manage", "检查服务配置")); err != nil {
		t.Fatal(err)
	}
	if err = f.SubmitOnce(t.Context()); err != nil || cl.submissions != 1 {
		t.Fatal("bound management work did not dispatch", err)
	}
	_, err = f.db.Exec("INSERT INTO hb_feishu_targets(origin,choice) VALUES(?,'default')", p.Fingerprint(r.Origin))
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got := f.route(r.Origin); got.Target != r.Target || got.Binding != nil {
		t.Fatal("configuration default overrode explicit prior choice")
	}
	bad := c
	bad.Routes = append([]Route(nil), c.Routes...)
	bad.Routes[0].DefaultTarget = "unconfigured"
	raw, _ = json.Marshal(bad)
	if _, err = Parse(raw); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("unconfigured default accepted")
	}
}
