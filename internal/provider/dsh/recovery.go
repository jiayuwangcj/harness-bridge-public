package dsh

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type nativeReceipt struct {
	Attempt     string     `json:"attempt"`
	Fingerprint string     `json:"fingerprint"`
	Scope       string     `json:"scope"`
	Session     string     `json:"session"`
	Outcome     *p.Outcome `json:"outcome,omitempty"`
}
type recoveryJournal struct {
	Version   string                    `json:"version"`
	Bindings  map[string]string         `json:"bindings"`
	Receipts  map[string]*nativeReceipt `json:"receipts"`
	Mutations map[string]string         `json:"mutations"`
}

func (d *Provider) openRecovery() error {
	lock, err := os.OpenFile(filepath.Join(d.config.StateDir, "owner.lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return p.ErrUnavailable
	}
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		lock.Close()
		return p.ErrConflict
	}
	d.lock = lock
	ok := false
	defer func() {
		if !ok {
			_ = d.Close()
		}
	}()
	d.journal = recoveryJournal{Version: Version, Bindings: map[string]string{}, Receipts: map[string]*nativeReceipt{}, Mutations: map[string]string{}}
	path := filepath.Join(d.config.StateDir, "registry.json")
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		ok = true
		return nil
	}
	raw, err := privatefile.ReadLimited(path, 64<<20)
	if err != nil {
		return err
	}
	if json.Unmarshal(raw, &d.journal) != nil || d.journal.Version != Version || d.journal.Bindings == nil || d.journal.Receipts == nil || d.journal.Mutations == nil {
		return p.ErrInvalid
	}
	ok = true
	return nil
}
func (d *Provider) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.active) != 0 || d.pluginActive != 0 {
		return p.ErrConflict
	}
	if d.lock == nil {
		return nil
	}
	err := d.lock.Close()
	d.lock = nil
	return err
}
func (d *Provider) saveRecovery() error {
	raw, err := json.Marshal(d.journal)
	if err != nil || len(raw) > 64<<20 {
		return p.ErrUnavailable
	}
	return privatefile.Write(filepath.Join(d.config.StateDir, "registry.json"), raw)
}
func (d *Provider) scope(o p.Origin, logical, workspace, fallback string) string {
	if logical == "" {
		logical = fallback
	}
	return p.Key(d.config.ID, o.Frontend, o.Platform, o.App, o.Tenant, o.Kind, o.Chat, o.Thread, o.Actor, logical, workspace)
}
func (d *Provider) reserve(in port.Invocation) (string, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if r := d.journal.Receipts[in.Task.ID]; r != nil {
		if r.Attempt != in.Task.Attempt || r.Fingerprint != p.Fingerprint(in.Task.Request) {
			return "", false, p.ErrConflict
		}
		return r.Session, false, nil
	}
	scope := d.scope(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace, in.Task.ID)
	for id, r := range d.journal.Receipts {
		if id != in.Task.ID && r.Scope == scope && r.Outcome == nil {
			return "", false, p.ErrConflict
		}
	}
	session := d.journal.Bindings[scope]
	if session == "" {
		session = "hb-" + scope
	} // Compatible with existing native state.
	d.journal.Receipts[in.Task.ID] = &nativeReceipt{Attempt: in.Task.Attempt, Fingerprint: p.Fingerprint(in.Task.Request), Scope: scope, Session: session}
	if err := d.saveRecovery(); err != nil {
		delete(d.journal.Receipts, in.Task.ID)
		return "", false, err
	}
	return session, true, nil
}

// Manage creates mappings only. A new management agent does not need a working
// project model/key to inspect or reset a proven idle logical session.
func (d *Provider) Manage(ctx context.Context, op p.AgentOperation, workspace string) (p.AgentResponse, error) {
	if op.Version != p.AgentVersion || op.ID == "" || op.Origin.Validate() != nil || op.Session == "" || !filepath.IsAbs(workspace) {
		return p.AgentResponse{}, p.ErrInvalid
	}
	if op.Target.Provider != d.config.ID {
		return p.AgentResponse{}, p.ErrForbidden
	}
	if op.Action == "plugins" {
		if op.Target.Capability != Capability || !d.pluginsAllowed(op.Origin) {
			return p.AgentResponse{}, p.ErrForbidden
		}
		raw, err := d.pluginOperation(ctx, p.Request{Origin: op.Origin, Target: op.Target, Workspace: op.Workspace, Session: op.Session}, workspace, op.ID, op.Arguments)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, err
	}
	scope := d.scope(op.Origin, op.Session, workspace, "")
	if op.Action == "usage" {
		var args struct{}
		decoder := json.NewDecoder(bytes.NewReader(op.Arguments))
		decoder.DisallowUnknownFields()
		if op.Target.Capability != Capability || len(op.Arguments) > 0 && (decoder.Decode(&args) != nil || decoder.Decode(new(any)) != io.EOF) {
			return p.AgentResponse{}, p.ErrInvalid
		}
		d.mu.Lock()
		if d.lock == nil {
			d.mu.Unlock()
			return p.AgentResponse{}, p.ErrUnavailable
		}
		// DSH receipts have no chronological ordinal: do not guess a "latest"
		// token count from random map order. Per-task usage remains in Result.
		d.mu.Unlock()
		data := map[string]any{"rate_limits_available": false}
		if d.balance != nil {
			data["balance"] = d.balance.ReadBalance(ctx)
		}
		raw, _ := json.Marshal(data)
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	busy := false
	for _, a := range d.active {
		busy = busy || a.scope == scope
	}
	for _, r := range d.journal.Receipts {
		busy = busy || r.Scope == scope && r.Outcome == nil
	}
	var data any
	switch op.Action {
	case "status":
		phase := "idle"
		if busy {
			phase = "requires_reconciliation"
		}
		data = map[string]any{"workspace": op.Workspace, "path": workspace, "next_model": p.ModelSelection{Model: d.config.Model.Model}, "phase": phase}
	case "reset", "session_select":
		if op.Action == "session_select" {
			var args struct {
				Choice string `json:"choice"`
			}
			decoder := json.NewDecoder(bytes.NewReader(op.Arguments))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&args) != nil || decoder.Decode(new(any)) != io.EOF || args.Choice != "new" {
				return p.AgentResponse{}, p.ErrUnsupported
			}
		}
		fingerprint := p.Fingerprint(struct {
			Op   p.AgentOperation
			Path string
		}{op, workspace})
		if prior, ok := d.journal.Mutations[op.ID]; ok {
			if prior != fingerprint {
				return p.AgentResponse{}, p.ErrConflict
			}
		} else {
			if busy {
				return p.AgentResponse{}, p.ErrConflict
			}
			old := d.journal.Bindings[scope]
			d.journal.Bindings[scope] = "hb-" + p.Key(scope, op.ID)
			d.journal.Mutations[op.ID] = fingerprint
			if d.saveRecovery() != nil {
				d.journal.Bindings[scope] = old
				delete(d.journal.Mutations, op.ID)
				return p.AgentResponse{}, p.ErrUnavailable
			}
		}
		data = map[string]string{"message": "新会话映射已保存，原历史保留；下次工程输入使用新 agent，失败任务没有重跑。"}
	default:
		return p.AgentResponse{}, p.ErrUnsupported
	}
	raw, _ := json.Marshal(data)
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
}

func (d *Provider) Reconcile(ctx context.Context, in port.Invocation) (p.Outcome, error) {
	d.mu.Lock()
	r := d.journal.Receipts[in.Task.ID]
	if r == nil {
		d.mu.Unlock()
		return p.Outcome{}, p.ErrNotFound
	}
	copy := *r
	active := d.active[in.Task.ID] != nil
	d.mu.Unlock()
	if copy.Attempt != in.Task.Attempt || copy.Fingerprint != p.Fingerprint(in.Task.Request) || copy.Scope != d.scope(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace, in.Task.ID) {
		return p.Outcome{}, p.ErrForbidden
	}
	if active {
		return p.Outcome{}, p.ErrConflict
	}
	if copy.Outcome != nil {
		return *copy.Outcome, nil
	}
	readCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(readCtx, d.config.NodeBinary, d.config.Worker)
	// No provider key, tools, user input or model is passed to the recovery process.
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "LANG=C.UTF-8"}
	command, _ := json.Marshal(map[string]string{"version": Version, "method": "reconcile", "session": copy.Session, "task": copy.Attempt, "workspace": in.Workspace, "sessions_root": filepath.Join(d.config.StateDir, copy.Session)})
	cmd.Stdin = bytes.NewReader(append(command, '\n'))
	cmd.Stderr = io.Discard
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	if cmd.Start() != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 4096), p.MaxPayload*2)
	if !scanner.Scan() {
		return p.Outcome{}, p.ErrUnavailable
	}
	var frame struct {
		Version string `json:"version"`
		Type    string `json:"type"`
		Result  struct {
			ErrorCode  string          `json:"errorCode"`
			TextSource string          `json:"textSource"`
			State      string          `json:"state"`
			Text       string          `json:"text"`
			Usage      json.RawMessage `json:"usage"`
			Model      *Model          `json:"actualModel"`
		} `json:"result"`
	}
	if json.Unmarshal(scanner.Bytes(), &frame) != nil || frame.Version != Version || frame.Type != "result" {
		return p.Outcome{}, p.ErrUnavailable
	}
	state := map[string]p.State{"completed": p.Succeeded, "failed": p.Failed, "cancelled": p.Cancelled}[frame.Result.State]
	if !state.Terminal() {
		return p.Outcome{}, p.ErrUnavailable
	}
	output, _ := json.Marshal(Input{Text: frame.Result.Text})
	out := p.Outcome{State: state, Result: p.Result{ErrorCode: p.NativeDiagnosticCode(frame.Result.ErrorCode), OutputSource: frame.Result.TextSource, Output: output, NativeSession: copy.Session, NativeRun: copy.Attempt, Usage: frame.Result.Usage}}
	if frame.Result.Model != nil {
		out.Result.Model = frame.Result.Model.Provider + "/" + frame.Result.Model.Model
	}
	if out.Result.Validate() != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.journal.Receipts[in.Task.ID].Outcome = &out
	if d.saveRecovery() != nil {
		return p.Outcome{}, p.ErrUnavailable
	}
	return out, nil
}

var _ port.Reconciler = (*Provider)(nil)
var _ port.AgentManager = (*Provider)(nil)
