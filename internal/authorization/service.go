package authorization

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const operationWindow = 3 * time.Minute

type Scope struct {
	Origin    p.Origin `json:"origin"`
	Workspace string   `json:"workspace"`
	Path      string   `json:"path"`
	Node      string   `json:"node"`
}

func (s Scope) Valid() bool {
	return s.Origin.Validate() == nil && p.ValidPeerID(s.Workspace) && absolute(s.Path) && p.ValidPeerID(s.Node)
}

func (s Scope) Matches(t p.Task) bool {
	r := t.Request
	return r.Parent == "" && t.Depth == 0 && r.Origin == s.Origin && r.Workspace == s.Workspace && r.WorkspacePath == s.Path && r.Target.Node == s.Node && r.Session != ""
}

type Action struct {
	Kind        string     `json:"kind"`
	Program     string     `json:"program"`
	Args        []string   `json:"args,omitempty"`
	Vault       string     `json:"vault,omitempty"`
	CAFile      string     `json:"ca_file,omitempty"`
	SSH         *SSHConfig `json:"ssh,omitempty"`
	WorkerAlias string     `json:"worker_alias,omitempty"`
}

type Config struct {
	Socket    string            `json:"socket"`
	StateDir  string            `json:"state_dir"`
	AgentUID  int               `json:"agent_uid"`
	AgentGID  int               `json:"agent_gid"`
	Endpoint  string            `json:"endpoint"`
	CAFile    string            `json:"ca_file,omitempty"`
	TokenFile string            `json:"token_file"`
	Scope     Scope             `json:"scope"`
	Actions   map[string]Action `json:"actions"`
	Web       *WebConfig        `json:"web,omitempty"`
}

type Request struct {
	Action    string `json:"action"`
	Task      string `json:"task"`
	Attempt   string `json:"attempt"`
	Operation string `json:"operation,omitempty"`
	ID        string `json:"id,omitempty"`
}

type Receipt struct {
	ID         string   `json:"id,omitempty"`
	Operation  string   `json:"operation,omitempty"`
	State      string   `json:"state"`
	Reason     string   `json:"reason,omitempty"`
	Expires    int64    `json:"expires_unix,omitempty"`
	Operations []string `json:"operations,omitempty"`
	Remote     bool     `json:"remote,omitempty"`
	Worker     bool     `json:"worker,omitempty"`
}

type record struct {
	Scope       Scope  `json:"scope"`
	Task        string `json:"task"`
	Attempt     string `json:"attempt"`
	Session     string `json:"session"`
	Fingerprint string `json:"fingerprint"`
	Remote      bool   `json:"remote,omitempty"`
	Worker      bool   `json:"worker,omitempty"`
}

type Service struct {
	config  Config
	db      *sql.DB
	tasks   port.Querier
	remotes sync.Map
	web     *webAccess
}

func Load(ctx context.Context, path string) (*Service, error) {
	if err := trustedPath(path, false); err != nil {
		return nil, err
	}
	raw, err := privatefile.Read(path)
	if err != nil {
		return nil, p.ErrInvalid
	}
	var c Config
	if decode(raw, &c) != nil || os.Geteuid() == 0 || !absolute(c.StateDir) || !c.Scope.Valid() || len(c.Actions) == 0 || len(c.Actions) > 32 {
		return nil, p.ErrInvalid
	}
	if c.Socket == "" && c.Web == nil || c.Socket != "" && (!absolute(c.Socket) || c.AgentUID <= 0 || c.AgentGID <= 0 || c.AgentUID == os.Geteuid()) {
		return nil, p.ErrInvalid
	}
	target, err := url.Parse(c.Endpoint)
	if err != nil || target.Scheme != "https" || trustedPath(c.TokenFile, false) != nil {
		return nil, p.ErrInvalid
	}
	if c.CAFile != "" && trustedPath(c.CAFile, false) != nil {
		return nil, p.ErrInvalid
	}
	for name, action := range c.Actions {
		if !p.ValidPeerID(name) || action.validate() != nil || action.remote() && c.Web == nil {
			return nil, p.ErrInvalid
		}
	}
	if trustedPath(c.StateDir, true) != nil {
		return nil, p.ErrForbidden
	}
	info, err := os.Stat(c.StateDir)
	if err != nil || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrForbidden
	}
	token, err := privatefile.Read(c.TokenFile)
	if err != nil || len(strings.TrimSpace(string(token))) < 32 {
		return nil, p.ErrForbidden
	}
	tasks, err := client.New(c.Endpoint, strings.TrimSpace(string(token)), c.CAFile)
	if err != nil {
		return nil, p.ErrInvalid
	}
	s, err := open(ctx, c, tasks)
	if err == nil && c.Web != nil {
		s.web, err = loadWeb(*c.Web)
		if err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, err
}

func open(ctx context.Context, c Config, tasks port.Querier) (*Service, error) {
	db, err := drivers.SQLite(ctx, filepath.Join(c.StateDir, "authorization.sqlite"))
	if err != nil {
		return nil, p.ErrUnavailable
	}
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS authorizations (
		id TEXT PRIMARY KEY, operation TEXT NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',
		expires INTEGER NOT NULL, started INTEGER NOT NULL DEFAULT 0, data TEXT NOT NULL
	)`)
	if err != nil {
		db.Close()
		return nil, p.ErrUnavailable
	}
	return &Service{config: c, db: db, tasks: tasks}, nil
}

func (s *Service) Close() error {
	s.remotes.Range(func(_, value any) bool {
		value.(*remoteSession).cancel()
		return true
	})
	return s.db.Close()
}

func (s *Service) task(ctx context.Context, id, attempt string, active bool) (p.Task, error) {
	t, err := s.tasks.Get(ctx, id)
	if err != nil {
		if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrNotFound) {
			return p.Task{}, p.ErrForbidden
		}
		return p.Task{}, p.ErrUnavailable
	}
	if id == "" || attempt == "" || t.ID != id || t.Attempt != attempt || !s.config.Scope.Matches(t) {
		return p.Task{}, p.ErrForbidden
	}
	if active && t.State != p.Running && t.State != p.Accepted {
		return p.Task{}, p.ErrConflict
	}
	return t, nil
}

func (s *Service) Request(ctx context.Context, req Request) (Receipt, error) {
	switch req.Action {
	case "start":
		if req.ID != "" || !p.ValidPeerID(req.Operation) {
			return Receipt{}, p.ErrInvalid
		}
	case "status", "cancel":
		if req.Operation != "" || !p.ValidDelegationID(req.ID) {
			return Receipt{}, p.ErrInvalid
		}
	case "list":
		if req.Operation != "" || req.ID != "" {
			return Receipt{}, p.ErrInvalid
		}
	default:
		return Receipt{}, p.ErrInvalid
	}
	t, err := s.task(ctx, req.Task, req.Attempt, req.Action == "start")
	if err != nil {
		return Receipt{}, err
	}
	if req.Action == "start" {
		return s.start(ctx, t, req.Operation)
	}
	if req.Action == "list" {
		names := make([]string, 0, len(s.config.Actions))
		for name := range s.config.Actions {
			names = append(names, name)
		}
		sort.Strings(names)
		return Receipt{State: "available", Operations: names}, nil
	}
	out, r, err := s.receipt(ctx, req.ID)
	if err != nil {
		return Receipt{}, err
	}
	if r.Scope != s.config.Scope || r.Session != t.Request.Session {
		return Receipt{}, p.ErrForbidden
	}
	if req.Action == "cancel" && out.State == "waiting" {
		if _, err := s.db.ExecContext(ctx, "UPDATE authorizations SET state='cancelled' WHERE id=? AND state='waiting'", req.ID); err != nil {
			return Receipt{}, p.ErrUnavailable
		}
		out, _, err = s.receipt(ctx, req.ID)
		if out.State == "cancelled" {
			if remote, ok := s.remotes.Load(req.ID); ok {
				remote.(*remoteSession).cancel()
			}
		}
	}
	return out, err
}

func (s *Service) start(ctx context.Context, t p.Task, operation string) (Receipt, error) {
	action, ok := s.config.Actions[operation]
	if !ok {
		return Receipt{}, p.ErrUnsupported
	}
	id := p.Key("authorization", t.ID, t.Attempt, operation)
	raw, err := json.Marshal(record{Scope: s.config.Scope, Task: t.ID, Attempt: t.Attempt, Session: t.Request.Session, Fingerprint: p.Fingerprint(action), Remote: action.remote(), Worker: action.WorkerAlias != ""})
	if err != nil {
		return Receipt{}, p.ErrUnavailable
	}
	expires := time.Now().Add(operationWindow).Unix()
	result, err := s.db.ExecContext(ctx, "INSERT INTO authorizations(id,operation,state,expires,data) VALUES(?,?,'waiting',?,?) ON CONFLICT DO NOTHING", id, operation, expires, string(raw))
	if err != nil {
		return Receipt{}, p.ErrUnavailable
	}
	if n, err := result.RowsAffected(); err == nil && n == 1 && action.SSH != nil {
		s.startRemote(id, action, t, time.Unix(expires, 0))
	}
	out, _, err := s.receipt(ctx, id)
	return out, err
}

func (s *Service) receipt(ctx context.Context, id string) (Receipt, record, error) {
	var out Receipt
	var r record
	var data string
	var started int64
	err := s.db.QueryRowContext(ctx, "SELECT id,operation,state,reason,expires,started,data FROM authorizations WHERE id=?", id).Scan(&out.ID, &out.Operation, &out.State, &out.Reason, &out.Expires, &started, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, record{}, p.ErrNotFound
	}
	if err != nil || json.Unmarshal([]byte(data), &r) != nil {
		return Receipt{}, record{}, p.ErrUnavailable
	}
	out.Remote = r.Remote
	out.Worker = r.Worker
	now := time.Now().Unix()
	if out.State == "waiting" && now >= out.Expires {
		out.State = "expired"
	}
	if out.State == "running" && now >= started+int64(operationWindow.Seconds()) {
		out.State, out.Reason = "unknown", "interrupted_check_original"
	}
	return out, r, nil
}

func (s *Service) Inspect(ctx context.Context, id string) (Receipt, Action, Scope, error) {
	if !p.ValidDelegationID(id) {
		return Receipt{}, Action{}, Scope{}, p.ErrInvalid
	}
	out, r, err := s.receipt(ctx, id)
	if err != nil {
		return Receipt{}, Action{}, Scope{}, err
	}
	action, ok := s.config.Actions[out.Operation]
	if r.Scope != s.config.Scope || !ok || p.Fingerprint(action) != r.Fingerprint {
		return out, Action{}, r.Scope, p.ErrConflict
	}
	return out, action, r.Scope, nil
}

func (s *Service) Approve(ctx context.Context, id string, password []byte) (Receipt, error) {
	return s.approve(ctx, id, password, func(ctx context.Context, action Action, password []byte) string {
		if action.validate() != nil {
			return "operation_config_invalid"
		}
		return action.run(ctx, password)
	})
}

func (s *Service) approve(ctx context.Context, id string, password []byte, run func(context.Context, Action, []byte) string) (Receipt, error) {
	defer clear(password)
	out, action, _, err := s.Inspect(ctx, id)
	if err != nil {
		return out, err
	}
	if out.State != "waiting" {
		return out, nil
	}
	if action.remote() {
		return out, p.ErrUnsupported
	}
	lock, err := os.OpenFile(filepath.Join(s.config.StateDir, "execution.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return out, p.ErrUnavailable
	}
	defer lock.Close()
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return out, p.ErrConflict
	}
	_, r, err := s.receipt(ctx, id)
	if err != nil {
		return out, err
	}
	t, err := s.task(ctx, r.Task, r.Attempt, true)
	if err != nil {
		return out, err
	}
	if t.Request.Session != r.Session {
		return out, p.ErrForbidden
	}
	if action.Kind == "bitwarden" && !acceptablePassword(password) {
		return out, p.ErrInvalid
	}
	now := time.Now().Unix()
	changed, err := s.db.ExecContext(ctx, "UPDATE authorizations SET state='running',started=? WHERE id=? AND state='waiting' AND expires>?", now, id, now)
	if err != nil {
		return out, p.ErrUnavailable
	}
	n, err := changed.RowsAffected()
	if err != nil {
		return out, p.ErrUnavailable
	}
	if n == 0 {
		out, _, err = s.receipt(ctx, id)
		return out, err
	}

	runCtx, cancel := context.WithTimeout(ctx, operationWindow-time.Second)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if _, err := s.task(runCtx, r.Task, r.Attempt, true); errors.Is(err, p.ErrConflict) || errors.Is(err, p.ErrForbidden) {
					cancel()
					return
				}
			}
		}
	}()
	reason := run(runCtx, action, password)
	interrupted := runCtx.Err() != nil
	cancel()
	<-stopped
	state := "succeeded"
	if reason != "" {
		state = "failed"
	}
	if interrupted || reason == "vault_lock_unconfirmed" {
		state = "unknown"
		if interrupted && reason != "vault_lock_unconfirmed" {
			reason = "interrupted_check_original"
		}
	}
	saveCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	_, err = s.db.ExecContext(saveCtx, "UPDATE authorizations SET state=?,reason=? WHERE id=? AND state='running'", state, reason, id)
	if err != nil {
		return out, p.ErrUnavailable
	}
	out.State, out.Reason = state, reason
	return out, nil
}

func (a Action) Description() string {
	if a.WorkerAlias != "" {
		return fmt.Sprintf("%s · %s · %s %q", a.WorkerAlias, a.Kind, a.Program, a.Args)
	}
	if a.SSH != nil {
		return fmt.Sprintf("%s@%s:%d · %s · %s %q", a.SSH.User, a.SSH.Host, a.SSH.Port, a.Kind, a.Program, a.Args)
	}
	if a.Kind == "sudo" {
		return fmt.Sprintf("sudo %q %q", a.Program, a.Args)
	}
	return "Bitwarden CLI 解锁验证并锁定"
}

func (a Action) remote() bool { return a.SSH != nil || a.WorkerAlias != "" }

func absolute(path string) bool { return filepath.IsAbs(path) && filepath.Clean(path) == path }
