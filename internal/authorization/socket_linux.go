package authorization

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"golang.org/x/sys/unix"
)

func (s *Service) Serve(ctx context.Context) error {
	lock, err := os.OpenFile(filepath.Join(s.config.StateDir, "listener.lock"), os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return p.ErrUnavailable
	}
	defer lock.Close()
	if unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) != nil {
		return p.ErrConflict
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE authorizations SET state=CASE state WHEN 'waiting' THEN 'failed' ELSE 'unknown' END,
reason='ssh_session_lost_on_restart' WHERE state IN ('waiting','running') AND json_extract(data,'$.remote')=1`); err != nil {
		return p.ErrUnavailable
	}
	if s.config.Socket == "" {
		return s.serveWeb(ctx)
	}
	if s.web == nil {
		return s.serveSocket(ctx)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- s.serveSocket(ctx) }()
	go func() { results <- s.serveWeb(ctx) }()
	first := <-results
	cancel()
	return errors.Join(first, <-results)
}

func (s *Service) serveSocket(ctx context.Context) error {
	path := s.config.Socket
	if trustedPath(filepath.Dir(path), true) != nil {
		return p.ErrForbidden
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return p.ErrUnavailable
		}
		if conn, err := net.DialTimeout("unix", path, time.Second); err == nil {
			conn.Close()
			return p.ErrConflict
		} else if !errors.Is(err, unix.ECONNREFUSED) && !errors.Is(err, unix.ENOENT) {
			return p.ErrUnavailable
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return p.ErrUnavailable
		}
	} else if !os.IsNotExist(err) {
		return p.ErrUnavailable
	}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return p.ErrUnavailable
	}
	defer l.Close()
	if os.Chown(path, -1, s.config.AgentGID) != nil || os.Chmod(path, 0660) != nil {
		return p.ErrForbidden
	}
	server := &http.Server{Handler: s.handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 4096}
	server.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		return context.WithValue(ctx, peerKey{}, matchesPeer(conn, s.config.AgentUID))
	}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return p.ErrUnavailable
	}
	return nil
}

func matchesPeer(conn net.Conn, uid int) bool {
	c, ok := conn.(*net.UnixConn)
	if !ok {
		return false
	}
	raw, err := c.SyscallConn()
	if err != nil {
		return false
	}
	var allowed bool
	err = raw.Control(func(fd uintptr) {
		credential, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		allowed = err == nil && int(credential.Uid) == uid
	})
	return err == nil && allowed
}
