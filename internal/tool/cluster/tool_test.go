package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type inspector struct {
	port.TaskClient
	calls []p.ClusterOperation
	fail  bool
}

func (i *inspector) InspectCluster(_ context.Context, op p.ClusterOperation) (p.ClusterSnapshot, error) {
	i.calls = append(i.calls, op)
	if i.fail {
		return p.ClusterSnapshot{}, p.ErrUnavailable
	}
	return p.ClusterSnapshot{Version: p.ClusterVersion}, nil
}
func TestClusterToolBindsOnlyAuthorizedRootAndFreshAgentRecoversRead(t *testing.T) {
	origin := p.Origin{Frontend: "front", Platform: "synthetic", App: "app", Tenant: "tenant", Kind: "p2p", Chat: "chat", Actor: "actor"}
	raw, _ := json.Marshal(Config{Origins: []p.Origin{origin}})
	source, err := New(raw)
	if err != nil {
		t.Fatal(err)
	}
	peer := &inspector{fail: true}
	in := port.Invocation{Task: p.Task{ID: "task-one", Attempt: "attempt-one", Request: p.Request{Origin: origin}}, Peers: peer}
	tools := source.Bind(in)
	if len(tools) != 1 {
		t.Fatal("missing cluster tool")
	}
	if _, err = tools[0].Call(t.Context(), port.ToolCall{ID: "read", Arguments: json.RawMessage(`{}`)}); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	in.Task.ID = "new-agent"
	in.Task.Attempt = "new-attempt"
	peer.fail = false
	tools = source.Bind(in)
	if _, err = tools[0].Call(t.Context(), port.ToolCall{ID: "read", Arguments: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if len(peer.calls) != 2 || peer.calls[0].Parent != "task-one" || peer.calls[1].Parent != "new-agent" || peer.calls[1].Origin != origin || peer.calls[1].ID == peer.calls[0].ID {
		t.Fatal("query proof escaped trusted root invocation")
	}
	for _, args := range []string{`{"origin":{}}`, `{"parent":"other"}`, `null`, `{} {}`} {
		if _, err = tools[0].Call(context.Background(), port.ToolCall{ID: "read", Arguments: json.RawMessage(args)}); !errors.Is(err, p.ErrInvalid) {
			t.Fatal("accepted caller authority", args, err)
		}
	}
	if len(peer.calls) != 2 {
		t.Fatal("invalid arguments issued requests")
	}
	foreign := in
	foreign.Task.Request.Origin.Actor = "other"
	if len(source.Bind(foreign)) != 0 {
		t.Fatal("foreign origin gained cluster tool")
	}
	child := in
	child.Task.Request.Parent = "parent"
	if len(source.Bind(child)) != 0 {
		t.Fatal("delegation inherited cluster tool")
	}
	direct := in
	direct.Peers = nil
	if len(source.Bind(direct)) != 0 {
		t.Fatal("standalone direct mode acquired cluster tool")
	}
}
