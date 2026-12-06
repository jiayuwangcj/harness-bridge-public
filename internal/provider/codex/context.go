package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (s *Provider) SupportsContext() bool { return true }

// Read the scoped rollout directly. Even app-server/authentication/model startup
// is unnecessary, so exhausted subscriptions do not affect history export.
func (s *Provider) ExportContext(ctx context.Context, op p.AgentOperation, workspace string) (p.ContextSnapshot, error) {
	v := p.ContextSnapshot{Version: p.ContextVersion, Workspace: op.Workspace, Path: workspace, Format: "codex.rollout.observable.v1"}
	if op.Version != p.AgentVersion || op.Origin.Validate() != nil || op.Session == "" || op.Target.Provider != s.config.ID || op.Target.Capability != Capability {
		return v, p.ErrForbidden
	}
	s.mu.Lock()
	ss := s.journal.Sessions[s.journal.Bindings[binding(op.Origin, op.Session, workspace)]]
	thread := ""
	if ss != nil {
		if ss.Scope != scope(op.Origin) || ss.Workspace != workspace {
			s.mu.Unlock()
			return v, p.ErrForbidden
		}
		thread = ss.Thread
		if thread == "" {
			thread = ss.Source
		}
	}
	s.mu.Unlock()
	if thread == "" {
		return v, nil
	}
	root := s.config.HistoryDir
	if root == "" {
		root = os.Getenv("CODEX_HOME")
	}
	if root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return v, err
		}
		root = filepath.Join(home, ".codex")
	}
	if !filepath.IsAbs(root) || strings.ContainsAny(thread, "/\\\x00") {
		return v, p.ErrInvalid
	}
	var found string
	entries := 0
	for _, name := range []string{"sessions", "archived_sessions"} {
		base := filepath.Join(root, name)
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if os.IsNotExist(err) && path == base {
				return fs.SkipDir
			}
			if err != nil {
				return err
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			entries++
			if entries > 100000 {
				return p.ErrUnavailable
			}
			if !d.Type().IsRegular() || !strings.HasSuffix(d.Name(), "-"+thread+".jsonl") {
				return nil
			}
			if found != "" {
				return p.ErrConflict
			}
			found = path
			return nil
		})
		if err != nil && !os.IsNotExist(err) {
			return v, err
		}
	}
	if found == "" {
		return v, p.ErrNotFound
	}
	f, err := os.Open(found)
	if err != nil {
		return v, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(io.LimitReader(f, 256<<20+1))
	scanner.Buffer(make([]byte, 4096), p.MaxContextBytes)
	verified := false
	total := 0
	scanned := 0
	for scanner.Scan() {
		if ctx.Err() != nil {
			return v, ctx.Err()
		}
		line := append([]byte(nil), scanner.Bytes()...)
		if !utf8.Valid(line) {
			return v, p.ErrInvalid
		}
		scanned += len(line) + 1
		if scanned > 256<<20 {
			return v, p.ErrInvalid
		}
		var row struct {
			Type      string          `json:"type"`
			Timestamp json.RawMessage `json:"timestamp"`
			Payload   json.RawMessage `json:"payload"`
		}
		if json.Unmarshal(line, &row) != nil {
			return v, p.ErrUnavailable
		}
		if row.Type == "session_meta" {
			var meta struct {
				ID  string `json:"id"`
				CWD string `json:"cwd"`
			}
			if json.Unmarshal(row.Payload, &meta) != nil || meta.ID != thread || meta.CWD != workspace {
				return v, p.ErrForbidden
			}
			verified = true
			continue
		}
		if !verified {
			return v, p.ErrForbidden
		}
		if row.Type != "response_item" {
			continue
		}
		var item struct {
			Type string `json:"type"`
			Role string `json:"role"`
		}
		if json.Unmarshal(row.Payload, &item) != nil {
			return v, p.ErrUnavailable
		}
		visible := item.Type == "message" && (item.Role == "user" || item.Role == "assistant")
		for _, kind := range []string{"function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output"} {
			visible = visible || item.Type == kind
		}
		if !visible {
			continue
		}
		// Preserve observable native payloads and time, excluding rollout credentials,
		// account metadata, developer instructions and hidden reasoning records.
		raw, err := json.Marshal(map[string]any{"type": row.Type, "timestamp": row.Timestamp, "payload": row.Payload})
		if err != nil {
			return v, err
		}
		total += len(raw) + 1
		if total > p.MaxContextBytes {
			return v, p.ErrInvalid
		}
		v.Records = append(v.Records, raw)
	}
	if scanner.Err() != nil {
		return v, p.ErrUnavailable
	}
	if !verified {
		return v, p.ErrForbidden
	}
	return v, nil
}
