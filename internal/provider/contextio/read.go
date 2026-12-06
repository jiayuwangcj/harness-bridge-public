package contextio

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type capped struct{ bytes.Buffer }

func (w *capped) Write(b []byte) (int, error) {
	if w.Len()+len(b) > 8192 {
		return 0, p.ErrInvalid
	}
	return w.Buffer.Write(b)
}

// The child receives no provider key, model, user input or tools. The complete
// export goes to a host-selected private file, never through a bounded IPC frame.
func Read(ctx context.Context, node, worker string, env []string, command any, path, fingerprint string) (p.ContextSnapshot, error) {
	if _, err := os.Lstat(path); err == nil {
		return readProof(path, fingerprint)
	} else if !errors.Is(err, os.ErrNotExist) {
		return p.ContextSnapshot{}, p.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	b, _ := json.Marshal(command)
	cmd := exec.CommandContext(ctx, node, worker)
	cmd.Env = env
	cmd.Stdin = bytes.NewReader(append(b, '\n'))
	cmd.Stderr = io.Discard
	out := &capped{}
	cmd.Stdout = out
	if cmd.Run() != nil {
		return p.ContextSnapshot{}, p.ErrUnavailable
	}
	var reply struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(bytes.TrimSpace(out.Bytes()), &reply) != nil || reply.Type != "context" {
		return p.ContextSnapshot{}, p.ErrUnavailable
	}
	return readProof(path, fingerprint)
}
func readProof(path, fingerprint string) (p.ContextSnapshot, error) {
	raw, err := privatefile.ReadLimited(path, p.MaxContextBytes+1<<20)
	if err != nil {
		return p.ContextSnapshot{}, err
	}
	var proof struct {
		Version     string            `json:"version"`
		Fingerprint string            `json:"fingerprint"`
		Snapshot    p.ContextSnapshot `json:"snapshot"`
	}
	if json.Unmarshal(raw, &proof) != nil || proof.Version != p.ContextVersion || proof.Fingerprint != fingerprint || proof.Snapshot.Version != p.ContextVersion {
		return p.ContextSnapshot{}, p.ErrConflict
	}
	return proof.Snapshot, nil
}
