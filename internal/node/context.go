package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/jiayuwangcj/harness-bridge-public/internal/contextarchive"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (e *Executor) contextOperation(ctx context.Context, op p.AgentOperation, w LocalWorkspace, provider port.Provider) (p.AgentResponse, error) {
	if op.Version != p.AgentVersion || !p.ValidContextID(op.ID) || op.Origin.Validate() != nil || op.Session == "" {
		return p.AgentResponse{}, p.ErrForbidden
	}
	response := func(v any, err error) (p.AgentResponse, error) {
		if err != nil {
			return p.AgentResponse{}, err
		}
		raw, err := json.Marshal(v)
		if err != nil || len(raw) > p.MaxPayload {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
	}
	scope := contextarchive.Scope(op, w.Path)
	if op.Action == "context_info" {
		x, ok := provider.(port.ContextReceiver)
		_, export := provider.(port.ContextExporter)
		return response(map[string]any{"version": p.ContextVersion, "receive": ok && x.SupportsContext(), "export": export}, nil)
	}
	if op.Action == "context_import" {
		x, ok := provider.(port.ContextReceiver)
		if !ok || !x.SupportsContext() {
			return p.AgentResponse{}, p.ErrUnsupported
		}
		var page p.ContextPage
		d := json.NewDecoder(bytes.NewReader(op.Arguments))
		d.DisallowUnknownFields()
		if d.Decode(&page) != nil || d.Decode(new(any)) != io.EOF {
			return p.AgentResponse{}, p.ErrInvalid
		}
		v, err := e.Archives.Import(ctx, scope, page)
		return response(v, err)
	}
	var args struct {
		Offset int `json:"offset"`
	}
	d := json.NewDecoder(bytes.NewReader(op.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF {
		return p.AgentResponse{}, p.ErrInvalid
	}
	v, err := e.Archives.Page(ctx, op.ID, "export", scope, args.Offset)
	if !errors.Is(err, p.ErrNotFound) {
		return response(v, err)
	}
	if args.Offset != 0 {
		return p.AgentResponse{}, p.ErrNotFound
	}
	exporter, ok := provider.(port.ContextExporter)
	if !ok {
		return p.AgentResponse{}, p.ErrUnsupported
	}
	snapshot, err := exporter.ExportContext(ctx, op, w.Path)
	if err != nil {
		return p.AgentResponse{}, err
	}
	if snapshot.Workspace != w.ID || snapshot.Path != w.Path {
		return p.AgentResponse{}, p.ErrForbidden
	}
	v, err = e.Archives.Export(ctx, op.ID, scope, snapshot)
	return response(v, err)
}
