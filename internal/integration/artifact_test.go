package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/direct"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func TestArtifactNativeIndependentNodeRoutingAndAuthenticatedGateway(t *testing.T) {
	implementation := &provider{id: "compute", capability: "test.compute.v1", kind: "compute", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
		if !strings.Contains(in.Prompt("take screenshot"), artifact.OutputInstructions) || !strings.Contains(in.ResultInstructions, "工作目录") {
			t.Error("executor did not bind the provider-independent output contract")
		}
		if err := os.WriteFile(filepath.Join(in.Workspace, "report.txt"), bytes.Repeat([]byte("original file\n"), 11000), 0600); err != nil {
			return p.Result{}, err
		}
		return p.Result{Output: json.RawMessage(`{"text":"[report](report.txt)"}`)}, nil
	}}
	e := cluster(t, map[string]*provider{"alpha/compute": implementation})
	check(t, e.executors["alpha"].EnableArtifacts(t.Context(), filepath.Join(t.TempDir(), "artifacts")))
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	r.Session = "artifact-session"
	for _, workspace := range e.executors["alpha"].Node.Workspaces {
		if workspace.ID == r.Workspace {
			r.WorkspacePath = workspace.Path
		}
	}
	e.service.Policy = append(e.service.Policy.(coordinator.ACL), coordinator.Grant{Subject: "frontend-a", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session})
	task, err := e.clients["frontend-a"].Submit(t.Context(), r)
	check(t, err)
	task = terminal(t, e.clients["frontend-a"], task.ID)
	var output struct {
		Manifest p.ArtifactManifest `json:"artifact_manifest"`
	}
	check(t, json.Unmarshal(task.Result.Output, &output))
	if len(output.Manifest.Artifacts) != 1 {
		t.Fatal("node did not snapshot before terminal event")
	}
	check(t, os.Remove(filepath.Join(r.WorkspacePath, "report.txt")))
	operation := p.AgentOperation{Version: p.AgentVersion, ID: "read-existing-artifact", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "artifacts"}
	operation.Arguments, _ = json.Marshal(map[string]any{"task": task.ID})
	out, err := e.clients["frontend-a"].Manage(t.Context(), operation, "")
	check(t, err)
	var manifest p.ArtifactManifest
	check(t, json.Unmarshal(out.Data, &manifest))
	if manifest.Artifacts[0] != output.Manifest.Artifacts[0] {
		t.Fatal("new caller changed snapshot")
	}
	foreign := operation
	foreign.Origin.Actor = "foreign"
	if _, err = e.clients["frontend-a"].Manage(t.Context(), foreign, ""); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("foreign origin read artifact", err)
	}
	ref := manifest.Artifacts[0]
	db := localDB(t)
	store, err := artifact.Open(t.Context(), db, filepath.Join(t.TempDir(), "published"))
	check(t, err)
	gateway, err := artifact.NewGateway(t.Context(), store, bytes.Repeat([]byte("x"), 32), artifact.GatewayConfig{PublicBaseURL: "https://download.example.invalid/hb-artifacts/"})
	check(t, err)
	tokens := coordinator.Tokens{{ID: "frontend-a", Role: "frontend", Token: strings.Repeat("frontend-a", 5)}, {ID: "frontend-b", Role: "frontend", Token: strings.Repeat("frontend-b", 5)}}
	server := httptest.NewServer((&httpapi.API{Service: e.service, Auth: tokens, Artifacts: gateway}).Handler())
	defer server.Close()
	publisher, err := client.New(server.URL, strings.Repeat("frontend-a", 5))
	check(t, err)
	var status p.ArtifactPublicationStatus
	for offset := int64(0); offset < ref.Size; {
		operation.Action = "artifact_read"
		operation.Arguments, _ = json.Marshal(map[string]any{"task": task.ID, "artifact": ref.ID, "offset": offset})
		out, err = e.clients["frontend-a"].Manage(t.Context(), operation, "")
		check(t, err)
		var page p.ArtifactPage
		check(t, json.Unmarshal(out.Data, &page))
		if page.Artifact != ref || page.Offset != offset {
			t.Fatal("wrong source page")
		}
		publication := p.ArtifactPublication{Version: p.ArtifactVersion, Task: task.ID, Attempt: task.Attempt, Origin: r.Origin, Action: "import", Page: page}
		status, err = publisher.PublishArtifact(t.Context(), publication)
		check(t, err)
		repeat, err := publisher.PublishArtifact(t.Context(), publication)
		check(t, err)
		if repeat.Offset != status.Offset || repeat.ID != status.ID {
			t.Fatal("lost publication ack was not idempotent")
		}
		offset = status.Offset
	}
	other, err := client.New(server.URL, strings.Repeat("frontend-b", 5))
	check(t, err)
	if _, err = other.PublishArtifact(t.Context(), p.ArtifactPublication{Version: p.ArtifactVersion, Task: task.ID, Attempt: task.Attempt, Origin: r.Origin, Action: "link", Page: p.ArtifactPage{Artifact: ref}}); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("cross instance publication allowed", err)
	}
	e.hub.Disconnect("alpha")
	u, err := url.Parse(status.URL)
	check(t, err)
	response, err := http.Get(server.URL + u.RequestURI())
	check(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	check(t, err)
	if response.StatusCode != 200 || int64(len(body)) != ref.Size || implementation.calls.Load() != 1 {
		t.Fatal("offline download depended on model or original node")
	}
}

func TestStandaloneArtifactsNeedNeitherHubNorPostgres(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store := localStore(t)
	providers := registry.New()
	implementation := &provider{id: "custom-harness", capability: "agent.custom.v1", kind: "agent", run: func(ctx context.Context, in port.Invocation) (p.Result, error) {
		if err := os.WriteFile(filepath.Join(in.Workspace, "output.txt"), []byte("standalone output"), 0600); err != nil {
			return p.Result{}, err
		}
		return p.Result{Output: json.RawMessage(`{"text":"[file](output.txt)"}`)}, nil
	}}
	check(t, providers.Register(implementation))
	journal, err := node.NewJournal(ctx, localDB(t))
	check(t, err)
	workspace := t.TempDir()
	executor, err := node.NewExecutor(ctx, "standalone", 1, providers, journal, []node.LocalWorkspace{{ID: "primary", Path: workspace, Resource: "local-worktree"}}, nil, nil)
	check(t, err)
	check(t, executor.EnableArtifacts(ctx, filepath.Join(t.TempDir(), "snapshots")))
	done := make(chan error, 1)
	go func() { done <- (direct.Runner{Store: store, Executor: executor}).Run(ctx) }()
	t.Cleanup(func() { cancel(); check(t, <-done) })
	r := request("local", "standalone", implementation.id, implementation.capability)
	r.Session = "local-session"
	r.WorkspacePath = workspace
	service := &coordinator.Service{Store: store, Policy: coordinator.ACL{{Subject: "local", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session}}}
	token := strings.Repeat("local-token", 5)
	server := httptest.NewServer((&httpapi.API{Service: service, Auth: coordinator.Tokens{{ID: "local", Role: "frontend", Token: token}}, Manager: executor}).Handler())
	defer server.Close()
	c, err := client.New(server.URL, token)
	check(t, err)
	eventually(t, func() bool { nodes, err := store.Nodes(ctx); return err == nil && len(nodes) == 1 })
	task, err := c.Submit(ctx, r)
	check(t, err)
	task = terminal(t, c, task.ID)
	args, _ := json.Marshal(map[string]string{"task": task.ID})
	out, err := c.Manage(ctx, p.AgentOperation{Version: p.AgentVersion, ID: "fresh-standalone-reader", Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, Session: r.Session, Action: "artifacts", Arguments: args}, "")
	check(t, err)
	var manifest p.ArtifactManifest
	check(t, json.Unmarshal(out.Data, &manifest))
	if len(manifest.Artifacts) != 1 || implementation.calls.Load() != 1 {
		t.Fatal("direct artifacts required Hub or reran native work")
	}
}
