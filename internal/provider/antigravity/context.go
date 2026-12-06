package antigravity

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"unicode/utf8"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func boundConversation(c conversation, scope, workspace, session string) bool {
	return (c.Scope == "" || c.Scope == scope) && (c.Workspace == "" || c.Workspace == workspace) && (c.Session == "" || c.Session == session)
}

func (s *Provider) ExportContext(ctx context.Context, op p.AgentOperation, workspace string) (p.ContextSnapshot, error) {
	snapshot := p.ContextSnapshot{Version: p.ContextVersion, Workspace: op.Workspace, Path: workspace, Format: "antigravity.transcript.observable.v1"}
	if op.Version != p.AgentVersion || op.Origin.Validate() != nil || op.Target.Provider != s.config.ID || op.Target.Capability != Capability || op.Session == "" || op.Workspace == "" || !filepath.IsAbs(workspace) || filepath.Clean(workspace) != workspace || op.WorkspacePath != "" && op.WorkspacePath != workspace {
		return snapshot, p.ErrForbidden
	}
	scope := s.sessionKey(op.Origin, workspace, op.Session, "")
	s.mu.Lock()
	c, found := s.journal.Conversations[scope]
	active := false
	for _, run := range s.active {
		if run.scope == scope || run.scope == "" && run.session == op.Session && run.workspace == workspace {
			active = true
		}
	}
	s.mu.Unlock()
	if active {
		return snapshot, p.ErrConflict
	}
	if !found || c.ID == "" {
		return snapshot, nil
	}
	if !boundConversation(c, scope, workspace, op.Session) || !p.ValidContextID(c.ID) {
		return snapshot, p.ErrForbidden
	}
	history := s.config.HistoryDir
	if history == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return snapshot, p.ErrUnavailable
		}
		history = filepath.Join(home, ".gemini", "antigravity-cli", "brain")
	}
	root, err := os.OpenRoot(history)
	if err != nil {
		if os.IsNotExist(err) {
			return snapshot, p.ErrNotFound
		}
		return snapshot, p.ErrUnavailable
	}
	defer root.Close()
	rel := ""
	for _, part := range []string{c.ID, ".system_generated", "logs", "transcript_full.jsonl"} {
		rel = filepath.Join(rel, part)
		info, err := root.Lstat(rel)
		if err != nil {
			if os.IsNotExist(err) {
				return snapshot, p.ErrNotFound
			}
			return snapshot, p.ErrUnavailable
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return snapshot, p.ErrForbidden
		}
		if part != "transcript_full.jsonl" && !info.IsDir() {
			return snapshot, p.ErrForbidden
		}
	}
	file, err := root.OpenFile(rel, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return snapshot, p.ErrUnavailable
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return snapshot, p.ErrForbidden
	}
	const readLimit = 64 << 20
	if info.Size() > readLimit {
		return snapshot, p.ErrInvalid
	}
	scanner := bufio.NewScanner(io.LimitReader(file, readLimit+1))
	scanner.Buffer(make([]byte, 4096), p.MaxContextBytes)
	total, read, lastIndex := 0, 0, -1
	seenUser := false
	for scanner.Scan() {
		if ctx.Err() != nil {
			return snapshot, ctx.Err()
		}
		line := scanner.Bytes()
		read += len(line) + 1
		if read > readLimit || !utf8.Valid(line) {
			return snapshot, p.ErrInvalid
		}
		var row map[string]json.RawMessage
		if json.Unmarshal(line, &row) != nil {
			return snapshot, p.ErrInvalid
		}
		var kind, source string
		var index int
		if json.Unmarshal(row["type"], &kind) != nil || json.Unmarshal(row["step_index"], &index) != nil || index <= lastIndex {
			return snapshot, p.ErrInvalid
		}
		lastIndex = index
		_ = json.Unmarshal(row["source"], &source)
		switch kind {
		case "SYSTEM_MESSAGE", "THINKING", "REASONING":
			continue
		case "USER_INPUT":
			if source != "USER_EXPLICIT" {
				return snapshot, p.ErrUnsupported
			}
			seenUser = true
		case "PLANNER_RESPONSE", "GENERIC":
			if source != "MODEL" {
				return snapshot, p.ErrUnsupported
			}
		default:
			return snapshot, p.ErrUnsupported
		}
		if !seenUser {
			return snapshot, p.ErrInvalid
		}
		if raw := row["truncated_fields"]; len(raw) > 0 {
			var value any
			if json.Unmarshal(raw, &value) != nil {
				return snapshot, p.ErrInvalid
			}
			switch v := value.(type) {
			case nil:
			case []any:
				if len(v) > 0 {
					return snapshot, p.ErrInvalid
				}
			case map[string]any:
				if len(v) > 0 {
					return snapshot, p.ErrInvalid
				}
			default:
				return snapshot, p.ErrInvalid
			}
		}
		record := map[string]json.RawMessage{}
		for _, key := range []string{"step_index", "type", "source", "status", "created_at", "content", "tool_calls"} {
			if value, ok := row[key]; ok {
				record[key] = value
			}
		}
		if content, ok := record["content"]; ok {
			var text string
			if json.Unmarshal(content, &text) != nil {
				return snapshot, p.ErrInvalid
			}
		}
		if calls, ok := record["tool_calls"]; ok {
			var values []map[string]json.RawMessage
			if json.Unmarshal(calls, &values) != nil {
				return snapshot, p.ErrInvalid
			}
			filtered := make([]map[string]json.RawMessage, 0, len(values))
			for _, value := range values {
				call := map[string]json.RawMessage{}
				for _, key := range []string{"id", "name", "args"} {
					if raw, ok := value[key]; ok {
						call[key] = raw
					}
				}
				filtered = append(filtered, call)
			}
			record["tool_calls"], _ = json.Marshal(filtered)
		}
		encoded, err := json.Marshal(record)
		if err != nil {
			return snapshot, p.ErrInvalid
		}
		total += len(encoded) + 1
		if total > p.MaxContextBytes {
			return snapshot, p.ErrInvalid
		}
		snapshot.Records = append(snapshot.Records, encoded)
	}
	if scanner.Err() != nil {
		return snapshot, p.ErrInvalid
	}
	after, err := file.Stat()
	if err != nil || after.Size() != info.Size() || after.ModTime() != info.ModTime() {
		return snapshot, p.ErrConflict
	}
	if !seenUser {
		return snapshot, p.ErrNotFound
	}
	return snapshot, nil
}
