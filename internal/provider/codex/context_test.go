package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestOfflineRolloutExportWithoutRPCOrCredentials(t *testing.T) {
	root := t.TempDir()
	work := filepath.Join(root, "project")
	home := filepath.Join(root, "native")
	dir := filepath.Join(home, "sessions", "synthetic-date")
	if os.MkdirAll(dir, 0700) != nil {
		t.Fatal("mkdir")
	}
	o := p.Origin{Frontend: "f", Platform: "feishu", App: "a", Tenant: "t", Kind: "group", Chat: "c", Thread: "topic", Actor: "u"}
	op := p.AgentOperation{Version: p.AgentVersion, ID: "export", Origin: o, Target: p.Target{Node: "n", Provider: "codex", Capability: Capability}, Workspace: "w", Session: "logical"}
	// No rpcClient, executable, provider authentication or model is available.
	s := &Provider{config: Config{ID: "codex", HistoryDir: home}, journal: journal{Bindings: map[string]string{binding(o, op.Session, work): "owned"}, Sessions: map[string]*session{"owned": {ID: "owned", Thread: "native-synthetic", Scope: scope(o), Workspace: work}}}}
	rows := []any{map[string]any{"type": "session_meta", "payload": map[string]string{"id": "native-synthetic", "cwd": work, "account_secret": "excluded"}}, map[string]any{"type": "response_item", "timestamp": "synthetic-time", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]string{"type": "input_text", "text": "未完成工作：中文<&>\n下一步"}}}}, map[string]any{"type": "response_item", "payload": map[string]string{"type": "function_call", "call_id": "c1", "name": "edit", "arguments": "{\"text\":\"raw\"}"}}, map[string]any{"type": "response_item", "payload": map[string]string{"type": "function_call_output", "call_id": "c1", "output": "already changed file"}}, map[string]any{"type": "response_item", "payload": map[string]string{"type": "reasoning", "text": "excluded-hidden"}}}
	var data bytes.Buffer
	for _, row := range rows {
		b, _ := json.Marshal(row)
		data.Write(b)
		data.WriteByte('\n')
	}
	path := filepath.Join(dir, "rollout-synthetic-native-synthetic.jsonl")
	if e := os.WriteFile(path, data.Bytes(), 0600); e != nil {
		t.Fatal(e)
	}
	snap, e := s.ExportContext(t.Context(), op, work)
	if e != nil {
		t.Fatal(e)
	}
	if len(snap.Records) != 3 || strings.Contains(string(marshalRecords(snap.Records)), "excluded") {
		t.Fatal("wrong native projection")
	}
	var decoded struct {
		Payload struct{ Content []struct{ Text string } }
	}
	if json.Unmarshal(snap.Records[0], &decoded) != nil || decoded.Payload.Content[0].Text != "未完成工作：中文<&>\n下一步" {
		t.Fatal("raw message changed")
	}
	after, _ := os.ReadFile(path)
	if !bytes.Equal(after, data.Bytes()) {
		t.Fatal("export mutated native history")
	}
	other := op
	other.Origin.Actor = "foreign"
	empty, e := s.ExportContext(t.Context(), other, work)
	if e != nil || len(empty.Records) != 0 {
		t.Fatal("foreign history leaked")
	}
	// A mismatching on-disk header must fail, never substitute unrelated history.
	rows[0] = map[string]any{"type": "session_meta", "payload": map[string]string{"id": "native-synthetic", "cwd": "/foreign"}}
	bad, _ := json.Marshal(rows[0])
	os.WriteFile(path, append(bad, '\n'), 0600)
	if _, e = s.ExportContext(context.Background(), op, work); !errors.Is(e, p.ErrForbidden) {
		t.Fatal("wrong cwd accepted", e)
	}
}

func marshalRecords(v any) []byte { b, _ := json.Marshal(v); return b }
