package authorization

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type workerStep struct {
	Action  Action `json:"action"`
	Expires int64  `json:"expires"`
}

type workerStatus struct {
	State  string `json:"state"`
	Reason string `json:"reason,omitempty"`
}

var workerUpgrade = websocket.Upgrader{HandshakeTimeout: 5 * time.Second, CheckOrigin: func(r *http.Request) bool {
	return r.Header.Get("Origin") == ""
}}

type workerInput struct {
	conn *websocket.Conn
}

func (w workerInput) Write(password []byte) (int, error) {
	_ = w.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := w.conn.WriteMessage(websocket.BinaryMessage, password); err != nil {
		return 0, err
	}
	return len(password), nil
}

func (w workerInput) Close() error { return nil }

func (s *Service) workerHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.RawQuery != "" || !websocket.IsWebSocketUpgrade(r) || r.Header.Get("Origin") != "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	id, task, attempt := r.Header.Get("X-HB-Receipt"), r.Header.Get("X-HB-Task"), r.Header.Get("X-HB-Attempt")
	receipt, action, _, err := s.Inspect(r.Context(), id)
	if err != nil || !receipt.Worker || action.WorkerAlias == "" || receipt.State != "waiting" {
		w.WriteHeader(http.StatusConflict)
		return
	}
	_, record, err := s.receipt(r.Context(), id)
	t, taskErr := s.task(r.Context(), task, attempt, true)
	if err != nil || taskErr != nil || record.Task != task || record.Attempt != attempt || t.Request.Session != record.Session {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	result, err := s.db.ExecContext(r.Context(), `UPDATE authorizations SET data=json_set(data,'$.worker_claimed',1)
WHERE id=? AND state='waiting' AND expires>? AND json_extract(data,'$.worker_claimed') IS NULL`, id, time.Now().Unix())
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		w.WriteHeader(http.StatusConflict)
		return
	}
	conn, err := workerUpgrade.Upgrade(w, r, nil)
	if err != nil {
		s.finishRemote(id, "failed", "worker_channel_unavailable")
		return
	}
	defer conn.Close()
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(receipt.Expires, 0))
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	conn.SetReadLimit(4096)
	_ = conn.SetReadDeadline(time.Unix(receipt.Expires, 0))
	_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	session := &remoteSession{ctx: ctx, cancel: cancel, record: t}
	s.remotes.Store(id, session)
	defer s.remotes.Delete(id)
	watchDone := make(chan struct{})
	defer close(watchDone)
	go s.watchRemote(session, watchDone)

	status := workerStatus{State: "failed", Reason: "worker_session_closed_before_input"}
	defer func() { s.finishRemote(id, status.State, status.Reason) }()
	if conn.WriteJSON(workerStep{Action: action, Expires: receipt.Expires}) != nil {
		return
	}
	var ready workerStatus
	if conn.ReadJSON(&ready) != nil {
		return
	}
	if ready.State != "ready" {
		status.Reason = "ssh_step_unavailable"
		return
	}
	session.mu.Lock()
	session.input = workerInput{conn}
	session.mu.Unlock()
	var terminal workerStatus
	readErr := conn.ReadJSON(&terminal)
	session.mu.Lock()
	defer session.mu.Unlock()
	session.input = nil
	if !session.sent {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			status = workerStatus{State: "expired", Reason: "ssh_approval_expired"}
		}
		return
	}
	status = workerStatus{State: "unknown", Reason: "ssh_result_unconfirmed"}
	if readErr == nil {
		switch {
		case terminal.State == "succeeded" && terminal.Reason == "":
			status = terminal
		case terminal.State == "failed" && terminal.Reason == "remote_authorization_or_operation_failed":
			status = terminal
		case terminal.State == "unknown" && terminal.Reason == "vault_lock_unconfirmed":
			status = terminal
		}
	}
}

func (c *Client) StartWorker(ctx context.Context, request Request, receipt Receipt) error {
	return c.startWorker(ctx, request, receipt, workerSSHCommand)
}

func (c *Client) startWorker(ctx context.Context, request Request, receipt Receipt, command func(context.Context, Action) *exec.Cmd) error {
	if !strings.HasPrefix(c.endpoint, "https://") || !receipt.Worker {
		return p.ErrUnsupported
	}
	transport, ok := c.http.Transport.(*http.Transport)
	if !ok {
		return p.ErrInvalid
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if transport.TLSClientConfig != nil {
		tlsConfig = transport.TLSClientConfig.Clone()
	}
	tlsConfig.NextProtos = []string{"http/1.1"}
	dialer := websocket.Dialer{TLSClientConfig: tlsConfig, NetDialContext: transport.DialContext, Proxy: transport.Proxy, HandshakeTimeout: 5 * time.Second}
	header := http.Header{
		"Authorization": []string{"Bearer " + c.token}, "X-Hb-Task": []string{request.Task},
		"X-Hb-Attempt": []string{request.Attempt}, "X-Hb-Receipt": []string{receipt.ID},
	}
	address := "wss://" + strings.TrimSuffix(strings.TrimPrefix(c.endpoint, "https://"), "/authorization") + "/worker"
	conn, response, err := dialer.DialContext(ctx, address, header)
	if err != nil {
		if response != nil {
			defer response.Body.Close()
			if response.StatusCode == http.StatusConflict {
				return nil
			}
			return fmt.Errorf("worker channel HTTPS %d: %w", response.StatusCode, p.ErrUnavailable)
		}
		return fmt.Errorf("worker channel could not connect: %w", p.ErrUnavailable)
	}
	conn.SetReadLimit(65536)
	_ = conn.SetReadDeadline(time.Now().Add(4 * time.Second))
	var step workerStep
	if conn.ReadJSON(&step) != nil {
		conn.Close()
		return fmt.Errorf("worker channel closed before sending the operation: %w", p.ErrUnavailable)
	}
	if step.Action.WorkerAlias == "" || step.Action.validate() != nil ||
		step.Expires != receipt.Expires || !time.Now().Before(time.Unix(step.Expires, 0)) {
		conn.Close()
		return fmt.Errorf("worker operation configuration invalid or expired: %w", p.ErrInvalid)
	}
	runCtx, cancel := context.WithDeadline(context.Background(), time.Unix(step.Expires, 0))
	_ = conn.SetReadDeadline(time.Unix(step.Expires, 0))
	go runWorker(runCtx, cancel, conn, command(runCtx, step.Action))
	return nil
}

func workerSSHCommand(ctx context.Context, action Action) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "/usr/bin/ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
		"-o", "ConnectTimeout=5", "-o", "ClearAllForwardings=yes", "-o", "ForwardAgent=no",
		"-o", "ControlMaster=no", "-o", "ControlPath=none", "--", action.WorkerAlias, action.remoteCommandLine())
	cmd.WaitDelay = 2 * time.Second
	return cmd
}

func runWorker(ctx context.Context, cancel context.CancelFunc, conn *websocket.Conn, cmd *exec.Cmd) {
	defer cancel()
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	conn.SetReadLimit(2048)
	report := func(s workerStatus) {
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		_ = conn.WriteJSON(s)
	}
	input, inErr := cmd.StdinPipe()
	output, outErr := cmd.StdoutPipe()
	if inErr != nil || outErr != nil || cmd.Start() != nil {
		report(workerStatus{State: "failed"})
		return
	}
	defer input.Close()
	var ready, submitted atomic.Bool
	go func() {
		kind, password, err := conn.ReadMessage()
		if err != nil || !ready.Load() || kind != websocket.BinaryMessage || len(password) < 2 || password[len(password)-1] != '\n' || !acceptablePassword(password[:len(password)-1]) {
			clear(password)
			cancel()
			return
		}
		submitted.Store(true)
		n, err := input.Write(password)
		want := len(password)
		clear(password)
		_ = input.Close()
		if err == nil && n == want {
			_, _, _ = conn.NextReader()
		}
		cancel()
	}()
	marker := make([]byte, len(remoteReady))
	if _, err := io.ReadFull(output, marker); err != nil || string(marker) != remoteReady {
		report(workerStatus{State: "failed"})
		cancel()
		_ = cmd.Wait()
		return
	}
	ready.Store(true)
	report(workerStatus{State: "ready"})
	_, _ = io.Copy(io.Discard, output)
	err := cmd.Wait()
	var exit *exec.ExitError
	switch {
	case !submitted.Load():
		report(workerStatus{State: "failed"})
	case err == nil:
		report(workerStatus{State: "succeeded"})
	case errors.As(err, &exit) && exit.ExitCode() == 21:
		report(workerStatus{State: "failed", Reason: "remote_authorization_or_operation_failed"})
	case errors.As(err, &exit) && exit.ExitCode() == 22:
		report(workerStatus{State: "unknown", Reason: "vault_lock_unconfirmed"})
	default:
		report(workerStatus{State: "unknown"})
	}
}
