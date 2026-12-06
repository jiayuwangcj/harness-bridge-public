package contextarchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func archiveFixture(t *testing.T) (*Store, p.Request) {
	t.Helper()
	db, e := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "archive.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { db.Close() })
	s, e := Open(t.Context(), db)
	if e != nil {
		t.Fatal(e)
	}
	return s, p.Request{Origin: p.Origin{Frontend: "f", Platform: "feishu", App: "a", Tenant: "tenant", Kind: "group", Chat: "c", Thread: "t", Actor: "u"}, Target: p.Target{Node: "n", Provider: "provider", Capability: "test"}, Session: "s", Workspace: "w", WorkspacePath: "/fake/project"}
}
func TestArchivePagedTransferLostAckNewCallerAndExactRawTool(t *testing.T) {
	s, r := archiveFixture(t)
	ctx := t.Context()
	scope := RequestScope(r)
	record, _ := json.Marshal(map[string]any{"role": "user", "text": strings.Repeat("中文<&>\n", 13000), "old_tool_call": "must not execute"})
	snap := p.ContextSnapshot{Version: p.ContextVersion, Workspace: r.Workspace, Path: r.WorkspacePath, Format: "synthetic", Records: []json.RawMessage{record}}
	page, e := s.Export(ctx, "archive", scope, snap)
	if e != nil {
		t.Fatal(e)
	}
	sum := page.Digest
	for offset := 0; ; {
		page, e = s.Page(ctx, "archive", "export", scope, offset)
		if e != nil {
			t.Fatal(e)
		}
		ack, e := s.Import(ctx, scope, page)
		if e != nil {
			t.Fatal(e)
		}
		// A fresh caller after an acknowledgement loss retries exact bytes.
		s = &Store{DB: s.DB}
		again, e := s.Import(ctx, scope, page)
		if e != nil || again.Offset != ack.Offset {
			t.Fatal("non-idempotent import", e)
		}
		offset += len(page.Data)
		if offset == page.Total {
			if !ack.Complete {
				t.Fatal("missing completeness proof")
			}
			break
		}
	}
	r.Context = &p.ContextRef{ID: "archive", Digest: sum}
	intro, tool, e := s.Bind(ctx, port.Invocation{Task: p.Task{Request: r}})
	if e != nil {
		t.Fatal(e)
	}
	if !strings.Contains(intro, "未截断") || strings.Contains(intro, string(record)) {
		t.Fatal("long input not paged")
	}
	var got bytes.Buffer
	for offset := 0; ; {
		raw, e := tool.Call(ctx, port.ToolCall{Arguments: json.RawMessage(mustMarshal(map[string]int{"offset": offset}))})
		if e != nil {
			t.Fatal(e)
		}
		var v struct {
			Next, Total int
			Text        string
			ReadOnly    bool `json:"read_only"`
		}
		if json.Unmarshal(raw, &v) != nil || !v.ReadOnly {
			t.Fatal("bad read")
		}
		got.WriteString(v.Text)
		if v.Next == v.Total {
			break
		}
		if v.Next <= offset {
			t.Fatal("no progress")
		}
		offset = v.Next
	}
	if !bytes.Equal(got.Bytes(), append(record, '\n')) {
		t.Fatal("history rewritten or truncated")
	}
	// All source identity dimensions plus destination/session/workspace/path bind independently.
	for _, mutate := range []func(*p.Request){func(r *p.Request) { r.Origin.Frontend += "x" }, func(r *p.Request) { r.Origin.Platform += "x" }, func(r *p.Request) { r.Origin.App += "x" }, func(r *p.Request) { r.Origin.Tenant += "x" }, func(r *p.Request) { r.Origin.Kind += "x" }, func(r *p.Request) { r.Origin.Chat += "x" }, func(r *p.Request) { r.Origin.Thread += "x" }, func(r *p.Request) { r.Origin.Actor += "x" }, func(r *p.Request) { r.Target.Node += "x" }, func(r *p.Request) { r.Target.Provider += "x" }, func(r *p.Request) { r.Target.Capability += "x" }, func(r *p.Request) { r.Session += "x" }, func(r *p.Request) { r.Workspace += "x" }, func(r *p.Request) { r.WorkspacePath += "x" }} {
		other := r
		mutate(&other)
		if _, _, e = s.Bind(ctx, port.Invocation{Task: p.Task{Request: other}}); !errors.Is(e, p.ErrForbidden) {
			t.Fatal("cross-scope read", e)
		}
	}
	if _, e = tool.Call(ctx, port.ToolCall{Arguments: json.RawMessage(`{"offset":0} {}`)}); !errors.Is(e, p.ErrInvalid) {
		t.Fatal("accepted trailing args")
	}
}
func mustMarshal(v any) string { b, _ := json.Marshal(v); return string(b) }
func TestArchiveCorruptionConflictsAndIncompleteProtection(t *testing.T) {
	s, r := archiveFixture(t)
	ctx := context.Background()
	scope := RequestScope(r)
	first, e := s.Export(ctx, "id", scope, p.ContextSnapshot{Version: p.ContextVersion, Format: "fake", Records: []json.RawMessage{json.RawMessage(`{"text":"original"}`)}})
	if e != nil {
		t.Fatal(e)
	}
	partial := first
	partial.Data = first.Data[:3]
	if _, e = s.Import(ctx, scope, partial); e != nil {
		t.Fatal(e)
	}
	r.Context = &p.ContextRef{ID: "id", Digest: first.Digest}
	if _, _, e = s.Bind(ctx, port.Invocation{Task: p.Task{Request: r}}); !errors.Is(e, p.ErrConflict) {
		t.Fatal("partial bound", e)
	}
	bad := partial
	bad.Data = []byte("xxx")
	if _, e = s.Import(ctx, scope, bad); !errors.Is(e, p.ErrConflict) {
		t.Fatal("conflicting retry accepted", e)
	}
	rest := first
	rest.Offset = 3
	rest.Data = first.Data[3:]
	if _, e = s.Import(ctx, scope, rest); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DB.Exec("UPDATE hb_context_archives SET data=? WHERE direction='import'", []byte(strings.Repeat("x", first.Total))); e != nil {
		t.Fatal(e)
	}
	if _, _, e = s.Bind(ctx, port.Invocation{Task: p.Task{Request: r}}); !errors.Is(e, p.ErrConflict) {
		t.Fatal("tamper accepted", e)
	}
	// Immutable snapshot survives retry when the native file has grown meanwhile.
	next, e := s.Export(ctx, "id", scope, p.ContextSnapshot{Version: p.ContextVersion, Format: "fake", Records: []json.RawMessage{json.RawMessage(`{"text":"new"}`)}})
	if e != nil || !bytes.Equal(next.Data, first.Data) {
		t.Fatal("export was recaptured")
	}
}

func TestEmptyNativeHistoryIsACompleteVerifiableArchive(t *testing.T) {
	s, r := archiveFixture(t)
	scope := RequestScope(r)
	page, e := s.Export(t.Context(), "empty", scope, p.ContextSnapshot{Version: p.ContextVersion, Format: "synthetic-empty", Workspace: r.Workspace, Path: r.WorkspacePath})
	if e != nil {
		t.Fatal(e)
	}
	if page.Total != 0 || !page.Complete || page.Digest != digest(nil) {
		t.Fatal("invalid empty snapshot")
	}
	ack, e := s.Import(t.Context(), scope, page)
	if e != nil || !ack.Complete {
		t.Fatal("empty snapshot could not be received", e)
	}
}
