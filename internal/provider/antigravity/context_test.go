package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

var _ port.ContextExporter = (*Provider)(nil)

func historyFixture(t *testing.T) (*Provider, p.AgentOperation, string, string) {
	t.Helper()
	s, work, _, origin, target, _ := testProvider(t)
	in := invocation(origin, target, work, "history-task", "history-session", "synthetic input")
	if _, err := s.Execute(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	s.config.HistoryDir = filepath.Join(t.TempDir(), "brain")
	file := filepath.Join(s.config.HistoryDir, "conv-1", ".system_generated", "logs", "transcript_full.jsonl")
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	rows := []map[string]any{
		{"step_index": 0, "type": "USER_INPUT", "source": "USER_EXPLICIT", "content": "original\nuser input", "created_at": "2026-01-01T00:00:00Z"},
		{"step_index": 1, "type": "PLANNER_RESPONSE", "source": "MODEL", "tool_calls": []any{map[string]any{"name": "read_file", "args": map[string]string{"path": "synthetic-file"}, "hidden_signature": "do-not-export"}}, "thinking": "do-not-export", "model": "synthetic"},
		{"step_index": 2, "type": "GENERIC", "source": "MODEL", "content": "complete original tool result", "truncated_fields": map[string]any{}},
		{"step_index": 3, "type": "SYSTEM_MESSAGE", "source": "SYSTEM", "content": "private account and system instruction"},
		{"step_index": 4, "type": "PLANNER_RESPONSE", "source": "MODEL", "content": "complete answer\n```text\n\\n\n```"},
	}
	var body strings.Builder
	for _, row := range rows {
		b, _ := json.Marshal(row)
		body.Write(b)
		body.WriteByte('\n')
	}
	if err := os.WriteFile(file, []byte(body.String()), 0600); err != nil {
		t.Fatal(err)
	}
	op := p.AgentOperation{Version: p.AgentVersion, ID: "history-op", Origin: origin, Target: target, Workspace: in.Task.Request.Workspace, WorkspacePath: work, Session: in.Task.Request.Session}
	return s, op, work, file
}

func TestOfflineHistoryExportPreservesObservableOriginals(t *testing.T) {
	s, op, work, file := historyFixture(t)
	before, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(s.config.Binary, []byte("#!/bin/sh\nif [ \"$1\" = --version ]; then echo 1.5.19; exit 0; fi\nexit 9\n"), 0700); err != nil {
		t.Fatal(err)
	}
	snapshot, err := s.ExportContext(t.Context(), op, work)
	if err != nil || len(snapshot.Records) != 4 || snapshot.Path != work || snapshot.Format != "antigravity.transcript.observable.v1" {
		t.Fatal("export failed", err, len(snapshot.Records))
	}
	raw, _ := json.Marshal(snapshot.Records)
	if strings.Contains(string(raw), "do-not-export") || strings.Contains(string(raw), "private account") || strings.Contains(string(raw), "synthetic-model") {
		t.Fatal("non-observable metadata exported")
	}
	var user, answer struct{ Content string }
	_ = json.Unmarshal(snapshot.Records[0], &user)
	_ = json.Unmarshal(snapshot.Records[3], &answer)
	if user.Content != "original\nuser input" || answer.Content != "complete answer\n```text\n\\n\n```" {
		t.Fatal("original text or escapes changed")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	config, _ := json.Marshal(s.config)
	fresh, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.(*Provider).Close()
	next, err := fresh.(port.ContextExporter).ExportContext(t.Context(), op, work)
	a, _ := json.Marshal(snapshot)
	b, _ := json.Marshal(next)
	if err != nil || string(a) != string(b) {
		t.Fatal("fresh agent lost native history", err)
	}
	after, err := os.ReadFile(file)
	if err != nil || string(before) != string(after) {
		t.Fatal("export changed native transcript")
	}
}
func TestHistoryExportScopeLegacyMetadataAndActivity(t *testing.T) {
	s, op, work, _ := historyFixture(t)
	for _, mutate := range []func(*p.AgentOperation){func(o *p.AgentOperation) { o.Origin.Actor = "other" }, func(o *p.AgentOperation) { o.Origin.App = "other" }, func(o *p.AgentOperation) { o.Origin.Tenant = "other" }, func(o *p.AgentOperation) { o.Session = "other" }} {
		other := op
		mutate(&other)
		snapshot, err := s.ExportContext(t.Context(), other, work)
		if err != nil || len(snapshot.Records) != 0 {
			t.Fatal("foreign history exported", err)
		}
	}
	other := op
	other.Target.Provider = "other"
	if _, err := s.ExportContext(t.Context(), other, work); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("foreign provider accepted", err)
	}
	other = op
	other.WorkspacePath = filepath.Join(work, "other")
	if _, err := s.ExportContext(t.Context(), other, work); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("foreign work path accepted", err)
	}
	key := s.sessionKey(op.Origin, work, op.Session, "")
	c := s.journal.Conversations[key]
	c.Scope, c.Workspace, c.Session = "", "", ""
	s.journal.Conversations[key] = c
	if snap, err := s.ExportContext(t.Context(), op, work); err != nil || len(snap.Records) != 4 {
		t.Fatal("legacy binding could not export", err)
	}
	c.Scope = "foreign"
	s.journal.Conversations[key] = c
	if _, err := s.ExportContext(t.Context(), op, work); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("contradictory binding ignored", err)
	}
	c.Scope = key
	s.journal.Conversations[key] = c
	_, cancel := context.WithCancel(t.Context())
	s.active["active"] = &activeRun{session: op.Session, workspace: work, cancel: cancel}
	if _, err := s.ExportContext(t.Context(), op, work); !errors.Is(err, p.ErrConflict) {
		t.Fatal("live history exported", err)
	}
	delete(s.active, "active")
	cancel()
}
func TestHistoryExportRefusesMissingMalformedTruncatedAndSymlink(t *testing.T) {
	for _, kind := range []string{"missing", "invalid-json", "invalid-utf8", "truncated", "too-large", "file-link", "conversation-link", "unknown-type", "missing-user"} {
		t.Run(kind, func(t *testing.T) {
			s, op, work, file := historyFixture(t)
			switch kind {
			case "missing":
				os.Remove(file)
			case "invalid-json":
				os.WriteFile(file, []byte("broken\n"), 0600)
			case "invalid-utf8":
				os.WriteFile(file, []byte{0xff, '\n'}, 0600)
			case "truncated":
				os.WriteFile(file, []byte(`{"step_index":0,"type":"USER_INPUT","source":"USER_EXPLICIT","content":"truncated","truncated_fields":["content"]}`+"\n"), 0600)
			case "too-large":
				os.Truncate(file, 65<<20)
			case "file-link":
				other := filepath.Join(t.TempDir(), "foreign")
				os.Rename(file, other)
				os.Symlink(other, file)
			case "conversation-link":
				old := filepath.Join(s.config.HistoryDir, "conv-1")
				other := filepath.Join(t.TempDir(), "foreign")
				os.Rename(old, other)
				os.Symlink(other, old)
			case "unknown-type":
				os.WriteFile(file, []byte(`{"step_index":0,"type":"UNKNOWN_VISIBLE","source":"MODEL"}`+"\n"), 0600)
			case "missing-user":
				os.WriteFile(file, []byte(`{"step_index":0,"type":"GENERIC","source":"MODEL","content":"unbound result"}`+"\n"), 0600)
			}
			if _, err := s.ExportContext(t.Context(), op, work); err == nil {
				t.Fatal("unsafe or incomplete history accepted")
			}
		})
	}
}
