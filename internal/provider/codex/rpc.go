// Package codex integrates the native app-server protocol. It never shells out
// to codex exec and never shares another bridge's transport or session registry.
package codex

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type rpcMessage struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}
type rpcError struct {
	Code int             `json:"code"`
	Data json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string { return "codex_rpc_rejected" }

type rpcClient struct {
	mu      sync.Mutex
	writeMu sync.Mutex
	cmd     *exec.Cmd
	in      io.WriteCloser
	next    int64
	pending map[int64]chan rpcMessage
	done    chan struct{}
	once    sync.Once
	handle  func(rpcMessage)
}

func startRPC(binary string, args []string, handle func(rpcMessage)) (*rpcClient, error) {
	cmd := exec.Command(binary, args...)
	cmd.Stderr = io.Discard
	in, e := cmd.StdinPipe()
	if e != nil {
		return nil, p.ErrUnavailable
	}
	out, e := cmd.StdoutPipe()
	if e != nil {
		in.Close()
		return nil, p.ErrUnavailable
	}
	if e = cmd.Start(); e != nil {
		in.Close()
		return nil, p.ErrUnavailable
	}
	c := &rpcClient{cmd: cmd, in: in, pending: map[int64]chan rpcMessage{}, done: make(chan struct{}), handle: handle}
	go func() {
		defer func() { c.stop(); _ = cmd.Wait() }()
		scan := bufio.NewScanner(out)
		// Full native turns may contain more than the old 8 MiB transport limit.
		// History admission is independently bounded at MaxContextBytes; allow
		// JSON framing/escaping without killing the shared RPC connection.
		scan.Buffer(make([]byte, 65536), 2*p.MaxContextBytes)
		for scan.Scan() {
			var m rpcMessage
			if json.Unmarshal(scan.Bytes(), &m) != nil {
				continue
			}
			if len(m.ID) > 0 && m.Method == "" {
				var id int64
				if json.Unmarshal(m.ID, &id) != nil {
					continue
				}
				c.mu.Lock()
				ch := c.pending[id]
				c.mu.Unlock()
				if ch != nil {
					select {
					case ch <- m:
					default:
					}
				}
			} else if c.handle != nil {
				c.handle(m)
			}
		}
	}()
	return c, nil
}
func (c *rpcClient) stop() {
	c.once.Do(func() { close(c.done); c.in.Close(); _ = c.cmd.Process.Kill() })
}
func (c *rpcClient) send(v any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	select {
	case <-c.done:
		return p.ErrUnavailable
	default:
	}
	if f, ok := c.in.(*os.File); ok {
		_ = f.SetWriteDeadline(time.Now().Add(3 * time.Second))
		defer f.SetWriteDeadline(time.Time{})
	}
	if json.NewEncoder(c.in).Encode(v) != nil {
		c.stop()
		return p.ErrUnavailable
	}
	return nil
}
func (c *rpcClient) call(ctx context.Context, method string, args any, out any) error {
	c.mu.Lock()
	c.next++
	id := c.next
	ch := make(chan rpcMessage, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.pending, id); c.mu.Unlock() }()
	if e := c.send(map[string]any{"id": id, "method": method, "params": args}); e != nil {
		return e
	}
	timer := time.NewTimer(25 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return p.ErrUnavailable
	case <-timer.C:
		return p.ErrUnavailable
	case <-c.done:
		return p.ErrUnavailable
	case m := <-ch:
		if m.Error != nil {
			return m.Error
		}
		if out != nil && json.Unmarshal(m.Result, out) != nil {
			return p.ErrUnavailable
		}
		return nil
	}
}
func (c *rpcClient) respond(id json.RawMessage, result any) error {
	return c.send(map[string]any{"id": id, "result": result})
}
