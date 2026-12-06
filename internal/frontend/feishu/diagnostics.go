package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"path/filepath"
	"sync"
	"time"
)

type diagnosticOperation struct {
	InFlight            int       `json:"in_flight"`
	LastStarted         time.Time `json:"last_started,omitempty"`
	LastDurationMS      int64     `json:"last_duration_ms"`
	Calls               int64     `json:"calls"`
	Failures            int64     `json:"failures"`
	ConsecutiveFailures int64     `json:"consecutive_failures"`
	LastSuccess         time.Time `json:"last_success,omitempty"`
	LastFailure         time.Time `json:"last_failure,omitempty"`
	LastError           string    `json:"last_error,omitempty"`
}
type diagnostics struct {
	mu         sync.Mutex
	directory  string
	started    time.Time
	operations map[string]diagnosticOperation
}

func newDiagnostics(directory string) *diagnostics {
	return &diagnostics{directory: directory, started: time.Now().UTC(), operations: map[string]diagnosticOperation{}}
}
func (d *diagnostics) record(name string, err error) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	op := d.operations[name]
	op.Calls++
	if err == nil {
		op.LastSuccess = time.Now().UTC()
		op.ConsecutiveFailures = 0
		op.LastError = ""
	} else {
		op.Failures++
		op.ConsecutiveFailures++
		op.LastFailure = time.Now().UTC()
		op.LastError = "unavailable"
		var api *sendError
		if errors.As(err, &api) {
			op.LastError = api.Error()
		} else {
			for _, known := range []error{context.DeadlineExceeded, context.Canceled, errOperationPanic, p.ErrQueueFull, p.ErrForbidden, p.ErrInvalid, p.ErrConflict} {
				if errors.Is(err, known) {
					op.LastError = known.Error()
					break
				}
			}
		}
	}
	d.operations[name] = op
}
func (d *diagnostics) write() error {
	d.mu.Lock()
	raw, err := json.Marshal(struct {
		Version    string                         `json:"version"`
		Started    time.Time                      `json:"started"`
		Updated    time.Time                      `json:"updated"`
		Operations map[string]diagnosticOperation `json:"operations"`
	}{"hb.feishu.diagnostics.v1", d.started, time.Now().UTC(), d.operations})
	d.mu.Unlock()
	if err != nil {
		return p.ErrUnavailable
	}
	return privatefile.Write(filepath.Join(d.directory, "diagnostics.json"), raw)
}

func (d *diagnostics) begin(name string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	op := d.operations[name]
	op.InFlight++
	op.LastStarted = time.Now().UTC()
	d.operations[name] = op
}
func (d *diagnostics) end(name string) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	op := d.operations[name]
	if op.InFlight > 0 {
		op.InFlight--
	}
	op.LastDurationMS = time.Since(op.LastStarted).Milliseconds()
	d.operations[name] = op
}
