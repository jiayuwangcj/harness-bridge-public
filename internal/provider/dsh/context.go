package dsh

import (
	"context"
	"os"
	"path/filepath"

	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/contextio"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (d *Provider) SupportsContext() bool { return true }
func (d *Provider) ExportContext(ctx context.Context, op p.AgentOperation, workspace string) (p.ContextSnapshot, error) {
	v := p.ContextSnapshot{Version: p.ContextVersion, Workspace: op.Workspace, Path: workspace, Format: "dsh.events.observable.v1"}
	if op.Version != p.AgentVersion || op.Origin.Validate() != nil || op.Target.Provider != d.config.ID || op.Target.Capability != Capability || op.Session == "" || !filepath.IsAbs(workspace) {
		return v, p.ErrForbidden
	}
	scope := d.scope(op.Origin, op.Session, workspace, "")
	d.mu.Lock()
	session := d.journal.Bindings[scope]
	exists := false
	for _, r := range d.journal.Receipts {
		if r.Scope == scope && (session == "" || r.Session == session) {
			exists = true
			if session == "" {
				session = r.Session
			}
		}
	}
	d.mu.Unlock()
	if !exists {
		return v, nil
	}
	if session == "" {
		return v, p.ErrConflict
	}
	dir := filepath.Join(d.config.StateDir, "context")
	if os.MkdirAll(dir, 0700) != nil {
		return v, p.ErrUnavailable
	}
	fingerprint := p.Key(p.Fingerprint(op), workspace)
	path := filepath.Join(dir, fingerprint+".json")
	command := map[string]string{"version": Version, "method": "context", "session": session, "workspace": workspace, "workspace_id": op.Workspace, "sessions_root": filepath.Join(d.config.StateDir, session), "evidence": path, "fingerprint": fingerprint}
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "LANG=C.UTF-8"}
	v, err := contextio.Read(ctx, d.config.NodeBinary, d.config.Worker, env, command, path, fingerprint)
	if err == nil && (v.Path != workspace || v.Workspace != op.Workspace || v.Format != "dsh.events.observable.v1") {
		return v, p.ErrForbidden
	}
	return v, err
}
