package authorization

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type SSHConfig struct {
	Host       string `json:"host"`
	Port       int    `json:"port"`
	User       string `json:"user"`
	Identity   string `json:"identity_file"`
	KnownHosts string `json:"known_hosts_file"`
}

var sshHost = regexp.MustCompile(`^[[:alnum:]][[:alnum:].:-]{0,252}$`)
var sshUser = regexp.MustCompile(`^[[:alnum:]_][[:alnum:]_.-]{0,63}$`)

func remotePath(p string) bool { return path.IsAbs(p) && path.Clean(p) == p }

func (a Action) validateSSH() error {
	if a.WorkerAlias != "" {
		if a.SSH != nil || !sshHost.MatchString(a.WorkerAlias) {
			return p.ErrInvalid
		}
	} else {
		c := a.SSH
		if c == nil || !sshHost.MatchString(c.Host) || !sshUser.MatchString(c.User) || c.Port < 1 || c.Port > 65535 ||
			trustedPath("/usr/bin/ssh", false) != nil || trustedPath(c.Identity, false) != nil || trustedPath(c.KnownHosts, false) != nil {
			return p.ErrInvalid
		}
	}
	if !remotePath(a.Program) || strings.ContainsAny(a.Program, "\x00\r\n") || a.CAFile != "" {
		return p.ErrInvalid
	}
	switch a.Kind {
	case "sudo":
		if a.Vault == "" {
			return nil
		}
	case "bitwarden":
		if remotePath(a.Vault) && !strings.ContainsAny(a.Vault, "\x00\r\n") && (len(a.Args) == 0 || remotePath(a.Args[0])) {
			return nil
		}
	}
	return p.ErrInvalid
}

const remoteReady = "HB_INPUT_V1\n"

const remoteScript = `
mode=$1 program=$2
shift 2
umask 077
set +x
unset BW_SESSION
if [ "$mode" = bitwarden ]; then
    BITWARDENCLI_APPDATA_DIR=$1
    export BITWARDENCLI_APPDATA_DIR
    shift
    bw_state=$("$program" status --nointeraction 2>/dev/null) || exit 20
    case "$bw_state" in *'"status":"locked"'*) ;; *) exit 20 ;; esac
fi
printf 'HB_INPUT_V1\n'
IFS= read -r secret || exit 20
case "$mode" in
    sudo)
        printf '%s\n' "$secret" | /usr/bin/sudo -k -S -p '' -- "$program" "$@" >/dev/null 2>&1 || exit 21
        ;;
    bitwarden)
        lock_vault() {
            code=$?
            trap - EXIT
            "$program" lock --nointeraction >/dev/null 2>&1 || exit 22
            state=$("$program" status --nointeraction 2>/dev/null) || exit 22
            case "$state" in *'"status":"locked"'*) exit "$code" ;; *) exit 22 ;; esac
        }
        trap lock_vault EXIT
        trap 'exit 22' HUP INT TERM
        session=$(printf '%s\n' "$secret" | "$program" unlock --passwordfile /dev/fd/3 --raw --nointeraction 3<&0 2>/dev/null) || exit 21
        unset secret
        [ -n "$session" ] || exit 21
        state=$(BW_SESSION="$session" "$program" status --nointeraction 2>/dev/null) || exit 21
        case "$state" in *'"status":"unlocked"'*) ;; *) exit 21 ;; esac
        if [ "$#" -gt 0 ]; then
            BW_SESSION="$session" "$@" </dev/null >/dev/null 2>&1 || exit 21
        fi
        ;;
    *) exit 20 ;;
esac
unset secret session
`

func shellWord(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }

func (a Action) remoteCommandLine() string {
	words := []string{"/bin/sh", "-c", remoteScript, "hb-authorization", a.Kind, a.Program}
	if a.Kind == "bitwarden" {
		words = append(words, a.Vault)
	}
	words = append(words, a.Args...)
	for i := range words {
		words[i] = shellWord(words[i])
	}
	return strings.Join(words, " ")
}

func (a Action) sshCommand(ctx context.Context) *exec.Cmd {
	c := a.SSH
	cmd := exec.CommandContext(ctx, "/usr/bin/ssh", "-T", "-F", "/dev/null",
		"-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "IdentitiesOnly=yes",
		"-o", "GlobalKnownHostsFile=/dev/null", "-o", "UserKnownHostsFile="+c.KnownHosts,
		"-o", "ConnectTimeout=5", "-o", "ClearAllForwardings=yes", "-o", "ForwardAgent=no",
		"-o", "ControlMaster=no", "-i", c.Identity, "-l", c.User, "-p", strconv.Itoa(c.Port),
		"--", c.Host, a.remoteCommandLine())
	cmd.Env = []string{trustedEnvironment, "LANG=C"}
	cmd.WaitDelay = 2 * time.Second
	return cmd
}

type remoteSession struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	ctx    context.Context
	input  io.WriteCloser
	sent   bool
	record p.Task
}

func (s *Service) startRemote(id string, action Action, task p.Task, deadline time.Time) {
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	session := &remoteSession{ctx: ctx, cancel: cancel, record: task}
	s.remotes.Store(id, session)
	go s.runRemote(id, action.sshCommand(ctx), session)
}

func (s *Service) runRemote(id string, cmd *exec.Cmd, session *remoteSession) {
	defer session.cancel()
	defer s.remotes.Delete(id)
	input, inErr := cmd.StdinPipe()
	output, outErr := cmd.StdoutPipe()
	if inErr != nil || outErr != nil || cmd.Start() != nil {
		s.finishRemote(id, "failed", "ssh_start_failed")
		return
	}
	defer input.Close()
	watchDone := make(chan struct{})
	go s.watchRemote(session, watchDone)
	defer close(watchDone)

	marker := make([]byte, len(remoteReady))
	if _, err := io.ReadFull(output, marker); err != nil || string(marker) != remoteReady {
		expired := errors.Is(session.ctx.Err(), context.DeadlineExceeded)
		session.cancel()
		_ = cmd.Wait()
		if expired {
			s.finishRemote(id, "expired", "ssh_approval_expired")
		} else {
			s.finishRemote(id, "failed", "ssh_step_unavailable")
		}
		return
	}
	session.mu.Lock()
	session.input = input
	session.mu.Unlock()
	_, _ = io.Copy(io.Discard, output)
	err := cmd.Wait()
	session.mu.Lock()
	session.input = nil
	sent := session.sent
	session.mu.Unlock()
	state, reason := "unknown", "ssh_result_unconfirmed"
	var exit *exec.ExitError
	switch {
	case !sent && errors.Is(session.ctx.Err(), context.DeadlineExceeded):
		state, reason = "expired", "ssh_approval_expired"
	case !sent:
		state, reason = "failed", "ssh_session_closed_before_input"
	case err == nil:
		state, reason = "succeeded", ""
	case errors.As(err, &exit) && exit.ExitCode() == 21:
		state, reason = "failed", "remote_authorization_or_operation_failed"
	case errors.As(err, &exit) && exit.ExitCode() == 22:
		reason = "vault_lock_unconfirmed"
	}
	s.finishRemote(id, state, reason)
}

func (s *Service) watchRemote(session *remoteSession, done <-chan struct{}) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-session.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(session.ctx, 2*time.Second)
			t, err := s.task(ctx, session.record.ID, session.record.Attempt, true)
			cancel()
			if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrConflict) || err == nil && t.Request.Session != session.record.Request.Session {
				session.cancel()
				return
			}
		}
	}
}

func (s *Service) finishRemote(id, state, reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = s.db.ExecContext(ctx, "UPDATE authorizations SET state=?,reason=? WHERE id=? AND state IN ('waiting','running')", state, reason, id)
}

func (s *Service) remoteReady(id string) bool {
	value, ok := s.remotes.Load(id)
	if !ok {
		return false
	}
	session := value.(*remoteSession)
	session.mu.Lock()
	defer session.mu.Unlock()
	return session.ctx.Err() == nil && session.input != nil && !session.sent
}

func (s *Service) submitRemote(ctx context.Context, id string, password []byte) error {
	defer clear(password)
	if !acceptablePassword(password) {
		return p.ErrInvalid
	}
	out, action, _, err := s.Inspect(ctx, id)
	if err != nil {
		return err
	}
	if !out.Remote || out.State != "waiting" || !action.remote() {
		return p.ErrConflict
	}
	value, ok := s.remotes.Load(id)
	if !ok {
		return p.ErrConflict
	}
	session := value.(*remoteSession)
	t, err := s.task(ctx, session.record.ID, session.record.Attempt, true)
	if err != nil || t.Request.Session != session.record.Request.Session {
		return p.ErrForbidden
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.ctx.Err() != nil || session.input == nil || session.sent {
		return p.ErrConflict
	}
	now := time.Now().Unix()
	result, err := s.db.ExecContext(ctx, "UPDATE authorizations SET state='running',started=? WHERE id=? AND state='waiting' AND expires>?", now, id, now)
	if err != nil {
		return p.ErrUnavailable
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return p.ErrConflict
	}
	session.sent = true
	line := make([]byte, len(password)+1)
	copy(line, password)
	line[len(password)] = '\n'
	defer clear(line)
	if n, err := session.input.Write(line); err != nil || n != len(line) {
		session.cancel()
		return fmt.Errorf("SSH input unconfirmed: %w", p.ErrUnavailable)
	}
	_ = session.input.Close()
	return nil
}
