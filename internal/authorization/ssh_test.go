package authorization

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

func testSSH(t *testing.T) SSHConfig {
	t.Helper()
	if _, err := os.Stat("/usr/bin/ssh"); err != nil {
		t.Skip("OpenSSH client unavailable")
	}
	_, host, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hostKey, err := ssh.NewSignerFromKey(host)
	if err != nil {
		t.Fatal(err)
	}
	_, identity, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	identitySigner, err := ssh.NewSignerFromKey(identity)
	if err != nil {
		t.Fatal(err)
	}
	config := &ssh.ServerConfig{
		PublicKeyCallback: func(meta ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			if meta.User() == "fixture" && string(key.Marshal()) == string(identitySigner.PublicKey().Marshal()) {
				return nil, nil
			}
			return nil, errUnknownSSHUser{}
		},
	}
	config.AddHostKey(hostKey)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serveTestSSH(conn, config)
		}
	}()
	dir := t.TempDir()
	identityFile := filepath.Join(dir, "id")
	hostsFile := filepath.Join(dir, "known_hosts")
	block, err := ssh.MarshalPrivateKey(identity, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(identityFile, pem.EncodeToMemory(block), 0600); err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().(*net.TCPAddr)
	known := "[" + addr.IP.String() + "]:" + strings.Split(addr.String(), ":")[1] + " " + string(ssh.MarshalAuthorizedKey(hostKey.PublicKey()))
	if err := os.WriteFile(hostsFile, []byte(known), 0600); err != nil {
		t.Fatal(err)
	}
	return SSHConfig{Host: addr.IP.String(), Port: addr.Port, User: "fixture", Identity: identityFile, KnownHosts: hostsFile}
}

type errUnknownSSHUser struct{}

func (errUnknownSSHUser) Error() string { return "unknown test SSH identity" }

func serveTestSSH(conn net.Conn, config *ssh.ServerConfig) {
	defer conn.Close()
	server, channels, globals, err := ssh.NewServerConn(conn, config)
	if err != nil {
		return
	}
	defer server.Close()
	go ssh.DiscardRequests(globals)
	for pending := range channels {
		if pending.ChannelType() != "session" {
			_ = pending.Reject(ssh.UnknownChannelType, "session only")
			continue
		}
		channel, requests, err := pending.Accept()
		if err != nil {
			return
		}
		go func() {
			defer channel.Close()
			for req := range requests {
				var payload struct{ Command string }
				if req.Type != "exec" || ssh.Unmarshal(req.Payload, &payload) != nil {
					_ = req.Reply(false, nil)
					continue
				}
				if strings.Contains(payload.Command, "'/fixture-disconnect'") {
					_ = req.Reply(true, nil)
					_, _ = io.WriteString(channel, remoteReady)
					_, _ = io.ReadFull(channel, make([]byte, 1))
					_ = server.Close()
					return
				}
				cmd := exec.Command("/bin/sh", "-c", payload.Command)
				cmd.Stdout, cmd.Stderr = channel, channel.Stderr()
				stdin, err := cmd.StdinPipe()
				if err != nil || cmd.Start() != nil {
					_ = req.Reply(false, nil)
					return
				}
				_ = req.Reply(true, nil)
				go func() {
					_, _ = io.Copy(stdin, channel)
					_ = stdin.Close()
				}()
				_ = cmd.Wait()
				_, _ = channel.SendRequest("exit-status", false, ssh.Marshal(struct{ Code uint32 }{uint32(cmd.ProcessState.ExitCode())}))
				return
			}
		}()
	}
}

func TestRemoteAuthorizationOverSSHAndTLS(t *testing.T) {
	t.Run("direct", func(t *testing.T) { testRemoteAuthorization(t, false) })
	t.Run("worker", func(t *testing.T) { testRemoteAuthorization(t, true) })
}

func testRemoteAuthorization(t *testing.T, worker bool) {
	t.Helper()
	sshConfig := testSSH(t)
	vault := t.TempDir()
	bw := filepath.Join(t.TempDir(), "bw")
	script := `#!/bin/sh
case "$1" in
    status)
        if [ -e "$BITWARDENCLI_APPDATA_DIR/locked" ] && [ -z "${BW_SESSION:-}" ]; then
            printf '{"status":"locked"}'
        elif [ "${BW_SESSION:-}" = synthetic-vault-session ]; then
            printf '{"status":"unlocked"}'
        else
            exit 1
        fi
        ;;
    unlock)
        IFS= read -r received < /dev/fd/3 || exit 3
        [ "$received" = 'synthetic-main-pass' ] || { echo 'synthetic-auth-error' >&2; exit 4; }
        rm -f "$BITWARDENCLI_APPDATA_DIR/locked"
        printf 'synthetic-vault-session'
        echo 'synthetic-sensitive-stderr' >&2
        ;;
    lock) touch "$BITWARDENCLI_APPDATA_DIR/locked" ;;
    *) exit 9 ;;
esac`
	if err := os.WriteFile(bw, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	const operatorToken = "operator-only-fixture-password-token"
	const agentToken = "fixture-agent-token-not-for-browser-auth"
	c, tasks := fixture(t)
	c.Actions["verify-vault"] = Action{Kind: "bitwarden", Program: bw, Vault: vault, SSH: &sshConfig}
	if worker {
		c.Actions["verify-vault"] = Action{Kind: "bitwarden", Program: bw, Vault: vault, WorkerAlias: "fixture"}
	}
	s, err := open(t.Context(), c, tasks)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	s.web = &webAccess{config: WebConfig{Operator: "operator"}, agent: agentToken, operator: operatorToken}
	const prefix = "/hb-authorization"
	server := httptest.NewUnstartedServer(http.StripPrefix(prefix, s.webHandler()))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	browser := server.Client()
	browser.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	agent := &Client{http: browser, endpoint: server.URL + prefix + "/authorization", token: agentToken}
	start := func(req Request) (Receipt, error) {
		receipt, err := agent.Request(t.Context(), req)
		if err == nil && worker && receipt.State == "waiting" {
			err = agent.startWorker(t.Context(), req, receipt, func(ctx context.Context, action Action) *exec.Cmd {
				if action.WorkerAlias != "fixture" || action.SSH != nil {
					t.Fatal("worker received a controller SSH identity")
				}
				action.SSH = &sshConfig
				return action.sshCommand(ctx)
			})
		}
		return receipt, err
	}

	phase := func(id, state string) {
		t.Helper()
		until := time.Now().Add(4 * time.Second)
		for {
			r, _, err := s.receipt(t.Context(), id)
			if err != nil {
				t.Fatal(err)
			}
			if r.State == state && (state != "waiting" || s.remoteReady(id)) {
				return
			}
			if time.Now().After(until) {
				t.Fatalf("expected remote state %s, received %s (%s)", state, r.State, r.Reason)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	request := func(method, id, token string, data url.Values, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+prefix+"/approve/"+id, strings.NewReader(data.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth("operator", token)
		resp, err := browser.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("approval HTTP status %d, want %d, error %v", resp.StatusCode, want, err)
		}
		if want == http.StatusSeeOther && resp.Header.Get("Location") != id {
			t.Fatal("approval redirect did not keep the gateway prefix")
		}
		for _, secret := range []string{"synthetic-main-pass", "synthetic-sensitive-stderr", "synthetic-vault-session", "synthetic-auth-error"} {
			if strings.Contains(string(body), secret) {
				t.Fatal("approval response contained fixture credential or raw output")
			}
		}
		return string(body)
	}
	matching := regexp.MustCompile(`name="csrf" value="([a-f0-9]{64})"`)
	for _, attempt := range []struct{ id, attempt, password, result string }{
		{"parent", "attempt", "synthetic-main-pass", "succeeded"},
		{"fresh", "attempt-fresh", "wrong-fixture-value", "failed"},
	} {
		if err := os.WriteFile(filepath.Join(vault, "locked"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		receipt, err := start(Request{Action: "start", Task: attempt.id, Attempt: attempt.attempt, Operation: "verify-vault"})
		if err != nil || !receipt.Remote || receipt.Worker != worker {
			t.Fatalf("missing remote receipt: %v %v", receipt, err)
		}
		phase(receipt.ID, "waiting")
		duplicate, err := start(Request{Action: "start", Task: attempt.id, Attempt: attempt.attempt, Operation: "verify-vault"})
		if err != nil || duplicate.ID != receipt.ID {
			t.Fatalf("request retry did not reuse remote receipt: %v", err)
		}
		request(http.MethodGet, receipt.ID, agentToken, nil, http.StatusUnauthorized)
		page := request(http.MethodGet, receipt.ID, operatorToken, nil, http.StatusOK)
		csrf := matching.FindStringSubmatch(page)
		if len(csrf) != 2 {
			t.Fatal("authorized page has no password form")
		}
		form := url.Values{"csrf": {"forged"}, "password": {attempt.password}}
		request(http.MethodPost, receipt.ID, operatorToken, form, http.StatusBadRequest)
		form.Set("csrf", csrf[1])
		request(http.MethodPost, receipt.ID, operatorToken, form, http.StatusSeeOther)
		request(http.MethodPost, receipt.ID, operatorToken, form, http.StatusConflict)
		phase(receipt.ID, attempt.result)
		request(http.MethodGet, receipt.ID, operatorToken, nil, http.StatusOK)
		if _, err := os.Stat(filepath.Join(vault, "locked")); err != nil {
			t.Fatal("remote fixture vault was not locked")
		}
		var record string
		if err := s.db.QueryRow("SELECT data || reason FROM authorizations WHERE id=?", receipt.ID).Scan(&record); err != nil ||
			strings.Contains(record, attempt.password) || strings.Contains(record, "synthetic-vault-session") {
			t.Fatalf("stored receipt verification failed: %v", err)
		}
	}
	for _, setup := range []struct{ operation, state string }{
		{"cancel-waiting", "cancelled"},
		{"fake-prompt", "failed"},
	} {
		program := bw
		if setup.operation == "fake-prompt" {
			program = filepath.Join(t.TempDir(), "imposter")
			if err := os.WriteFile(program, []byte("#!/bin/sh\nprintf 'Password: '\nexit 1\n"), 0700); err != nil {
				t.Fatal(err)
			}
		}
		action := c.Actions["verify-vault"]
		action.Program = program
		c.Actions[setup.operation] = action
		req := Request{Action: "start", Task: "parent", Attempt: "attempt", Operation: setup.operation}
		receipt, err := start(req)
		if err != nil {
			t.Fatal(err)
		}
		if setup.state == "cancelled" {
			phase(receipt.ID, "waiting")
			req.Action, req.ID, req.Operation = "cancel", receipt.ID, ""
			if _, err := agent.Request(t.Context(), req); err != nil {
				t.Fatal(err)
			}
		}
		phase(receipt.ID, setup.state)
		page := request(http.MethodGet, receipt.ID, operatorToken, nil, http.StatusOK)
		if matching.MatchString(page) || !strings.Contains(page, fmt.Sprintf("<dd>%s", setup.state)) {
			t.Fatal("inactive or untrusted SSH session offered a password form")
		}
	}
	disconnect := Request{Action: "start", Task: "parent", Attempt: "attempt", Operation: "disconnect"}
	action := c.Actions["verify-vault"]
	action.Program = "/fixture-disconnect"
	c.Actions[disconnect.Operation] = action
	receipt, err := start(disconnect)
	if err != nil {
		t.Fatal(err)
	}
	phase(receipt.ID, "waiting")
	approval := request(http.MethodGet, receipt.ID, operatorToken, nil, http.StatusOK)
	csrf := matching.FindStringSubmatch(approval)
	if len(csrf) != 2 {
		t.Fatal("disconnection test did not expose a password form")
	}
	request(http.MethodPost, receipt.ID, operatorToken, url.Values{"csrf": {csrf[1]}, "password": {"synthetic-main-pass"}}, http.StatusSeeOther)
	phase(receipt.ID, "unknown")
}
