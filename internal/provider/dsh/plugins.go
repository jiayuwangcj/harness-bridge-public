package dsh

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// Native plugins execute as the service user. Grant explicitly to complete
// origins; enabling them never silently grants access to every hosted bot.
type PluginConfig struct {
	AllowedOrigins []p.Origin `json:"allowed_origins"`
}

func (d *Provider) pluginsAllowed(o p.Origin) bool {
	if d.config.Plugins == nil {
		return false
	}
	for _, allowed := range d.config.Plugins.AllowedOrigins {
		if allowed == o {
			return true
		}
	}
	return false
}
func (d *Provider) pluginRoot(r p.Request, workspace string) string {
	return filepath.Join(d.config.StateDir, "plugins", p.Key(p.Fingerprint(r.Origin), p.Fingerprint(r.Target), r.Workspace, r.Session, workspace))
}

type pluginArguments struct {
	Action    string         `json:"action"`
	Operation string         `json:"operation,omitempty"`
	Name      string         `json:"name,omitempty"`
	Version   string         `json:"version,omitempty"`
	Config    map[string]any `json:"config,omitempty"`
	Query     string         `json:"query,omitempty"`
}

var pluginName = regexp.MustCompile(`^(?:@[a-z0-9][a-z0-9._-]*/)?[a-z0-9][a-z0-9._-]*$`)
var pluginVersionPattern = regexp.MustCompile(`^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)

func (d *Provider) pluginOperation(ctx context.Context, request p.Request, workspace, id string, raw json.RawMessage) (json.RawMessage, error) {
	if !d.pluginsAllowed(request.Origin) || request.Origin.Validate() != nil || request.Session == "" || !filepath.IsAbs(workspace) || request.Target.Provider != d.config.ID || request.Target.Capability != Capability || id == "" {
		return nil, p.ErrForbidden
	}
	var args pluginArguments
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if len(raw) > 65536 || decoder.Decode(&args) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, p.ErrInvalid
	}
	switch args.Action {
	case "list", "status", "recover", "install", "enable", "disable", "search":
	default:
		return nil, p.ErrInvalid
	}
	root := d.pluginRoot(request, workspace)
	id = p.Key("dsh-plugin-operation", id)
	fingerprint := p.Fingerprint(struct {
		Scope     string
		Arguments pluginArguments
	}{root, args})
	command := map[string]any{"version": Version, "method": "plugins", "root": root, "id": id, "fingerprint": fingerprint, "arguments": args}
	input, _ := json.Marshal(command)
	if args.Action == "install" {
		if !pluginName.MatchString(args.Name) || !pluginVersionPattern.MatchString(args.Version) {
			return nil, p.ErrInvalid
		}
		// A durable dispatch intent is acknowledged before network/package work.
		// Existing intents never launch another installer, including after restart.
		d.mu.Lock()
		if d.lock == nil {
			d.mu.Unlock()
			return nil, p.ErrUnavailable
		}
		dir := filepath.Join(root, "dispatch")
		if os.MkdirAll(dir, 0700) != nil {
			d.mu.Unlock()
			return nil, p.ErrUnavailable
		}
		path := filepath.Join(dir, id+".json")
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0600)
		if os.IsExist(err) {
			raw, e := privatefile.Read(path)
			d.mu.Unlock()
			var prior struct {
				Fingerprint string `json:"fingerprint"`
			}
			if e != nil || json.Unmarshal(raw, &prior) != nil || prior.Fingerprint != fingerprint {
				return nil, p.ErrConflict
			}
			return json.Marshal(map[string]string{"id": id, "state": "dispatched", "recovery": "Use list/status/recover; this acknowledgement does not confirm installation or activation."})
		}
		if err != nil {
			d.mu.Unlock()
			return nil, p.ErrUnavailable
		}
		proof, _ := json.Marshal(map[string]any{"id": id, "fingerprint": fingerprint, "state": "dispatching", "action": args.Action, "name": args.Name, "version": args.Version, "pid": os.Getpid()})
		_, err = file.Write(proof)
		if err == nil {
			err = file.Sync()
		}
		closeErr := file.Close()
		if err != nil || closeErr != nil {
			d.mu.Unlock()
			return nil, p.ErrUnavailable
		}
		d.pluginActive++
		d.mu.Unlock()
		go func() {
			defer func() { d.mu.Lock(); d.pluginActive--; d.mu.Unlock() }()
			_, _ = d.runPluginCommand(context.Background(), root, id, input)
			finished, _ := json.Marshal(map[string]any{"id": id, "fingerprint": fingerprint, "state": "finished", "action": args.Action, "name": args.Name, "version": args.Version})
			_ = privatefile.Write(path, finished)
		}()
		return json.Marshal(map[string]string{"id": id, "state": "dispatched", "recovery": "Use list/status to inspect installation; capabilities apply only to a later turn after saved."})
	}
	return d.runPluginCommand(ctx, root, id, input)
}

func (d *Provider) runPluginCommand(ctx context.Context, root, id string, input []byte) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 150*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, d.config.NodeBinary, d.config.Worker)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 3 * time.Second
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + root, "LANG=C.UTF-8"}
	cmd.Stdin = bytes.NewReader(append(input, '\n'))
	cmd.Stderr = io.Discard
	var output boundedPluginOutput
	cmd.Stdout = &output
	unknown := func() (json.RawMessage, error) {
		value, _ := json.Marshal(map[string]string{"id": id, "state": "unknown", "recovery": "Query list/status/recover using this operation ID; do not reinstall to recover a lost response."})
		return value, nil
	}
	d.mu.Lock()
	if d.lock == nil {
		d.mu.Unlock()
		return nil, p.ErrUnavailable
	}
	d.pluginActive++
	d.mu.Unlock()
	defer func() { d.mu.Lock(); d.pluginActive--; d.mu.Unlock() }()
	// Linux's parent-death signal belongs to the spawning OS thread.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if cmd.Run() != nil {
		return unknown()
	}
	var frame struct {
		Version string          `json:"version"`
		Type    string          `json:"type"`
		Data    json.RawMessage `json:"data"`
	}
	if json.Unmarshal(bytes.TrimSpace(output.Bytes()), &frame) != nil || frame.Version != Version || frame.Type != "plugins" || !json.Valid(frame.Data) {
		return unknown()
	}
	return frame.Data, nil
}

type boundedPluginOutput struct{ bytes.Buffer }

func (w *boundedPluginOutput) Write(v []byte) (int, error) {
	if w.Len()+len(v) > p.MaxPayload {
		return 0, p.ErrInvalid
	}
	return w.Buffer.Write(v)
}

type pluginTool struct {
	provider   *Provider
	invocation port.Invocation
}

func (t *pluginTool) Definition() port.ToolDefinition {
	return port.ToolDefinition{Name: "hb_dsh_plugins", Description: "Manage this authorized DSH conversation's persistent native plugins. list/search discover capabilities; install requires an exact npm name/version and skips build scripts. Changes apply next turn, not the running agent. status/recover with the original operation ID inspect saved proof without reinstalling. Native plugins execute as the service user; Web-only bundles may need unavailable services. Never claim loaded from an installation receipt alone.", Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["action"],"properties":{"action":{"type":"string","enum":["list","search","install","enable","disable","status","recover"]},"operation":{"type":"string"},"name":{"type":"string"},"version":{"type":"string"},"config":{"type":"object"},"query":{"type":"string"}}}`)}
}
func (t *pluginTool) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	in := t.invocation
	return t.provider.pluginOperation(ctx, in.Task.Request, in.Workspace, p.Key(in.Task.ID, in.Task.Attempt, call.ID), call.Arguments)
}
