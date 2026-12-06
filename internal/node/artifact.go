package node

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
)

func (e *Executor) EnableArtifacts(ctx context.Context, root string) error {
	store, err := artifact.Open(ctx, e.Journal.db, root)
	if err == nil {
		e.Artifacts = store
	}
	return err
}

func (e *Executor) captureArtifacts(ctx context.Context, t p.Task, workspace string, result *p.Result) {
	// An optional export bug must not erase proven native execution evidence.
	defer func() { _ = recover() }()
	if e.Artifacts == nil || len(result.Output) == 0 {
		return
	}
	var out map[string]json.RawMessage
	var text string
	if json.Unmarshal(result.Output, &out) != nil || json.Unmarshal(out["text"], &text) != nil || !artifact.HasLocalLinks(text) {
		return
	}
	manifest, err := e.Artifacts.Capture(ctx, t, workspace, text)
	if err != nil {
		return
	} // Execution evidence must survive an independent export failure.
	out["artifact_manifest"], _ = json.Marshal(manifest)
	raw, err := json.Marshal(out)
	if err == nil && len(raw) < p.MaxPayload-8192 {
		result.Output = raw
	}
}

func (e *Executor) artifactOperation(ctx context.Context, op p.AgentOperation) (p.AgentResponse, error) {
	if e.Artifacts == nil {
		return p.AgentResponse{}, p.ErrUnsupported
	}
	var args struct {
		Task     string `json:"task"`
		Artifact string `json:"artifact,omitempty"`
		Offset   int64  `json:"offset,omitempty"`
		Retry    bool   `json:"retry,omitempty"`
	}
	d := json.NewDecoder(bytes.NewReader(op.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF || args.Task == "" {
		return p.AgentResponse{}, p.ErrInvalid
	}
	t, err := e.Journal.Get(ctx, args.Task)
	if err != nil {
		return p.AgentResponse{}, err
	}
	r := t.Request
	if r.Origin != op.Origin || r.Target != op.Target || r.Workspace != op.Workspace || r.Session != op.Session {
		return p.AgentResponse{}, p.ErrForbidden
	}
	w, resolveErr := e.resolveWorkspace(r.Workspace, r.WorkspacePath)
	if resolveErr != nil || r.WorkspacePath != w.Path || !t.State.Terminal() {
		return p.AgentResponse{}, p.ErrConflict
	}
	var result any
	if op.Action == "artifact_read" {
		if !p.ArtifactDigest(args.Artifact) {
			return p.AgentResponse{}, p.ErrInvalid
		}
		result, err = e.Artifacts.Read(ctx, artifact.Scope(t), args.Artifact, args.Offset)
	} else {
		var out struct {
			Text string `json:"text"`
		}
		if t.Result == nil || json.Unmarshal(t.Result.Output, &out) != nil {
			return p.AgentResponse{}, p.ErrNotFound
		}
		if args.Retry {
			result, err = e.Artifacts.RetryCapture(ctx, t, w.Path, out.Text)
		} else {
			result, err = e.Artifacts.Capture(ctx, t, w.Path, out.Text)
		}
	}
	if err != nil {
		return p.AgentResponse{}, err
	}
	raw, err := json.Marshal(result)
	if err != nil || len(raw) > p.MaxPayload {
		return p.AgentResponse{}, p.ErrInvalid
	}
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
}
