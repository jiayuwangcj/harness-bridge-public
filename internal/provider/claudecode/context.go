package claudecode

import (
	"context"
	"os"
	"path/filepath"

	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/contextio"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (s *Provider) SupportsContext() bool { return true }
func (s *Provider) ExportContext(ctx context.Context, op p.AgentOperation, workspace string) (p.ContextSnapshot, error) {
	v := p.ContextSnapshot{Version: p.ContextVersion, Workspace: op.Workspace, Path: workspace, Format: "claude.transcript.observable.v1"}
	if op.Version != p.AgentVersion || op.Origin.Validate() != nil || op.Target.Provider != s.config.ID || op.Target.Capability != Capability || op.Session == "" || !filepath.IsAbs(workspace) {
		return v, p.ErrForbidden
	}
	r := p.Request{Origin: op.Origin, Target: op.Target, Workspace: op.Workspace, Session: op.Session}
	s.mu.Lock()
	ss, ok := s.journal.Sessions[scope(r, workspace)]
	nativePossible := ss.Started
	for _, receipt := range s.journal.Receipts {
		if receipt.Session == ss.ID && receipt.Scope == scope(r, workspace) && receipt.Phase != "preparing" {
			nativePossible = true
		}
	}
	s.mu.Unlock()
	if !ok || !nativePossible {
		return v, nil
	}
	dir := filepath.Join(s.config.StateDir, "context")
	if os.MkdirAll(dir, 0700) != nil {
		return v, p.ErrUnavailable
	}
	fingerprint := p.Key(p.Fingerprint(op), workspace)
	path := filepath.Join(dir, fingerprint+".json")
	home := filepath.Join(s.config.StateDir, "native")
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "LANG=C.UTF-8", "CLAUDE_CONFIG_DIR=" + home}
	command := map[string]any{"version": Version, "method": "context", "runtime": s.config.Runtime, "session": ss.ID, "workspace": workspace, "workspace_id": op.Workspace, "native_home": home, "evidence": path, "fingerprint": fingerprint}
	v, err := contextio.Read(ctx, s.config.NodeBinary, s.config.Worker, env, command, path, fingerprint)
	if err == nil && (v.Path != workspace || v.Workspace != op.Workspace || v.Format != "claude.transcript.observable.v1") {
		return v, p.ErrForbidden
	}
	return v, err
}
