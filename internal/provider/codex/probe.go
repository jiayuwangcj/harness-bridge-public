package codex

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// probeNative checks the app-server protocol hb actually needs instead of
// pinning a CLI version. A newer Codex build is accepted when it can start the
// app-server, complete initialize, and answer the read-only model catalog.
func probeNative(binary string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	rpc, err := startRPC(binary, []string{"app-server", "--listen", "stdio://"}, nil)
	if err != nil {
		return "", p.ErrUnavailable
	}
	defer rpc.stop()
	var initialized struct {
		UserAgent string `json:"userAgent"`
	}
	if err := rpc.call(ctx, "initialize", map[string]any{
		"clientInfo":   map[string]string{"name": "harness-bridge", "version": "0.1.0"},
		"capabilities": map[string]bool{"experimentalApi": true},
	}, &initialized); err != nil {
		return "", p.ErrUnsupported
	}
	if err := rpc.send(map[string]string{"method": "initialized"}); err != nil {
		return "", p.ErrUnavailable
	}
	// A missing method proves the protocol is incompatible. Authentication or
	// network failures are surfaced later by /models and /usage and must not
	// reject an otherwise usable CLI at startup.
	var catalog json.RawMessage
	if err := rpc.call(ctx, "model/list", map[string]any{"limit": 1, "cursor": nil, "includeHidden": false}, &catalog); err != nil {
		var rejected *rpcError
		if errors.As(err, &rejected) && rejected.Code == -32601 {
			return "", p.ErrUnsupported
		}
	}
	return initialized.UserAgent, nil
}
