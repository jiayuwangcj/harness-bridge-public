package authorization

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const trustedEnvironment = "PATH=/usr/bin:/bin:/usr/sbin:/sbin:/usr/local/bin"

func trustedPath(path string, directory bool) error {
	if !absolute(path) {
		return p.ErrInvalid
	}
	for {
		info, err := os.Lstat(path)
		if err != nil || (directory && !info.IsDir()) || (!directory && !info.Mode().IsRegular()) || info.Mode().Perm()&0022 != 0 {
			return p.ErrForbidden
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || stat.Uid != 0 && int(stat.Uid) != os.Geteuid() {
			return p.ErrForbidden
		}
		if path == "/" {
			return nil
		}
		path, directory = filepath.Dir(path), true
	}
}

func (a Action) validate() error {
	if len(a.Args) > 32 {
		return p.ErrInvalid
	}
	for _, arg := range a.Args {
		if len(arg) > 2048 || strings.ContainsAny(arg, "\x00\r\n") {
			return p.ErrInvalid
		}
	}
	if a.remote() {
		return a.validateSSH()
	}
	if trustedPath(a.Program, false) != nil {
		return p.ErrInvalid
	}
	switch a.Kind {
	case "sudo":
		if a.Vault != "" || a.CAFile != "" || trustedPath("/usr/bin/sudo", false) != nil {
			return p.ErrInvalid
		}
	case "bitwarden":
		if len(a.Args) != 0 || trustedPath(a.Vault, true) != nil || a.CAFile != "" && trustedPath(a.CAFile, false) != nil {
			return p.ErrInvalid
		}
		info, err := os.Stat(a.Vault)
		if err != nil || info.Mode().Perm()&0077 != 0 {
			return p.ErrInvalid
		}
	default:
		return p.ErrInvalid
	}
	return nil
}

func (a Action) run(ctx context.Context, password []byte) string {
	if a.Kind == "bitwarden" {
		return a.bitwarden(ctx, password)
	}
	args := append([]string{"-k", "--", a.Program}, a.Args...)
	cmd := exec.CommandContext(ctx, "/usr/bin/sudo", args...)
	cmd.Dir = "/"
	cmd.Env = []string{trustedEnvironment, "LANG=C"}
	if err := cmd.Run(); err != nil {
		return "sudo_failed_check_original"
	}
	return ""
}

func acceptablePassword(password []byte) bool {
	return len(password) > 0 && len(password) <= 1024 && !bytes.ContainsAny(password, "\x00\r\n")
}

func (a Action) bw(ctx context.Context, session []byte, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, a.Program, args...)
	cmd.Dir = a.Vault
	cmd.Env = []string{trustedEnvironment, "HOME=" + a.Vault, "LANG=C.UTF-8", "BITWARDENCLI_APPDATA_DIR=" + a.Vault}
	if a.CAFile != "" {
		cmd.Env = append(cmd.Env, "NODE_EXTRA_CA_CERTS="+a.CAFile)
	}
	if len(session) != 0 {
		cmd.Env = append(cmd.Env, "BW_SESSION="+string(session))
	}
	return cmd
}

type boundedOutput struct {
	buffer bytes.Buffer
}

func (b *boundedOutput) Write(data []byte) (int, error) {
	if b.buffer.Len()+len(data) > 4096 {
		return 0, io.ErrShortBuffer
	}
	return b.buffer.Write(data)
}

func capture(cmd *exec.Cmd) ([]byte, error) {
	var out boundedOutput
	cmd.Stdout = &out
	if err := cmd.Run(); err != nil {
		clear(out.buffer.Bytes())
		return nil, err
	}
	return out.buffer.Bytes(), nil
}

func (a Action) vaultStatus(ctx context.Context, session []byte) (string, error) {
	output, err := capture(a.bw(ctx, session, "status", "--nointeraction"))
	if err != nil {
		return "", err
	}
	defer clear(output)
	var status struct {
		State string `json:"status"`
	}
	if json.Unmarshal(output, &status) != nil || status.State != "unauthenticated" && status.State != "locked" && status.State != "unlocked" {
		return "", errors.New("invalid_bitwarden_status")
	}
	return status.State, nil
}

func (a Action) bitwarden(ctx context.Context, password []byte) (reason string) {
	status, err := a.vaultStatus(ctx, nil)
	if err != nil {
		return "vault_status_unavailable"
	}
	if status == "unauthenticated" {
		return "vault_login_required"
	}
	if status != "locked" {
		return "vault_not_locked"
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return "password_channel_unavailable"
	}
	defer reader.Close()
	if _, err := writer.Write(password); err != nil {
		writer.Close()
		return "password_channel_unavailable"
	}
	clear(password)
	if writer.Close() != nil {
		return "password_channel_unavailable"
	}
	cmd := a.bw(ctx, nil, "unlock", "--passwordfile", "/dev/fd/3", "--raw", "--nointeraction")
	cmd.ExtraFiles = []*os.File{reader}
	key, err := capture(cmd)
	defer clear(key)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		defer cancel()
		if a.bw(cleanup, nil, "lock", "--nointeraction").Run() != nil {
			reason = "vault_lock_unconfirmed"
			return
		}
		state, err := a.vaultStatus(cleanup, nil)
		if err != nil || state != "locked" {
			reason = "vault_lock_unconfirmed"
		}
	}()
	session := bytes.TrimSpace(key)
	if err != nil || len(session) == 0 || bytes.ContainsAny(session, "\x00\r\n") {
		return "vault_unlock_failed"
	}
	status, err = a.vaultStatus(ctx, session)
	if err != nil || status != "unlocked" {
		return "vault_unlock_unconfirmed"
	}
	return ""
}
