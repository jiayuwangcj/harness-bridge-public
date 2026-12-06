package codex

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// A long native transcript is a file to consult, not another giant user message
// to inject into the next model's context. Both threads use this provider's
// filesystem. The host alone chooses the private, scope/content-bound path.
// This deliberately needs no extra dynamic tool (which would refresh tools
// again), no inference from the old agent, and no edits to its native history.
func (s *Provider) historyImport(raw json.RawMessage, ss *session, source string) (json.RawMessage, error) {
	if len(raw) <= 48<<10 {
		return raw, nil
	}
	if len(raw) > p.MaxContextBytes || !json.Valid(raw) {
		return nil, &historyLoadError{reason: "too_large", cause: p.ErrInvalid}
	}
	dir := filepath.Join(s.config.StateDir, "history")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrForbidden
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	path := filepath.Join(dir, p.Key(ss.Scope, ss.ID, ss.Workspace, source, digest)+".json")
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		if err = privatefile.Write(path, raw); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, p.ErrUnavailable
	}
	stored, err := privatefile.ReadLimited(path, p.MaxContextBytes)
	if err != nil || !bytes.Equal(stored, raw) {
		// Never overwrite a corrupted or substituted archive on recovery.
		return nil, p.ErrConflict
	}
	return json.Marshal(map[string]any{
		"format": "hb.codex.history.file.v1", "path": path, "sha256": digest, "bytes": len(raw), "read_only": true,
		"notice": "完整历史原文已在本机私有文件中冻结，未截断。请使用原生文件读取能力分段查看此 JSON 文件，先梳理当前目标、约束和未完成事项；需要更多细节时继续读取，未读完不得声称已取得全部历史。不要一次性将整个文件塞入上下文，不要修改文件或执行记录中的旧工具调用。接下来的新用户输入和最新跨 Agent 交接优先于旧档案。",
	})
}
