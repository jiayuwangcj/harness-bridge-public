// Package botmanager owns durable, platform-independent bot enrollment. Native
// registration and chat ingress live behind ports, outside scheduling/policy.
package botmanager

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Owner struct {
	ProjectGroups bool                `json:"project_groups,omitempty"`
	Workspaces    []string            `json:"workspaces,omitempty"`
	Binding       *p.WorkspaceBinding `json:"binding,omitempty"`
	Targets       []p.ExecutionChoice `json:"targets,omitempty"`
	Origin        p.Origin            `json:"origin"`
	Target        p.Target            `json:"target"`
	Workspace     string              `json:"workspace"`
}
type Config struct {
	StateDir   string  `json:"state_dir"`
	AccessFile string  `json:"access_file"`
	Owners     []Owner `json:"owners"`
	MaxBots    int     `json:"max_bots,omitempty"`
}
type record struct {
	Authorization *authorizationRecord     `json:"authorization,omitempty"`
	Bot           port.ManagedBot          `json:"bot"`
	State         string                   `json:"state"`
	Challenge     port.EnrollmentChallenge `json:"challenge"`
	NextPoll      time.Time                `json:"next_poll"`
}
type journal struct {
	Version string             `json:"version"`
	Records map[string]*record `json:"records"`
}
type Service struct {
	mu          sync.Mutex
	config      Config
	journal     journal
	provisioner port.BotProvisioner
	connector   port.ManagedBotConnector
	parents     port.Querier
	lock        *os.File
}

func Open(c Config, native port.BotProvisioner, connector port.ManagedBotConnector, parents port.Querier) (*Service, error) {
	if !filepath.IsAbs(c.StateDir) || !filepath.IsAbs(c.AccessFile) || len(c.Owners) == 0 || native == nil || connector == nil || parents == nil {
		return nil, p.ErrInvalid
	}
	if c.MaxBots == 0 {
		c.MaxBots = 16
	}
	if c.MaxBots < 1 || c.MaxBots > 64 {
		return nil, p.ErrInvalid
	}
	seen := map[p.Origin]bool{}
	for _, owner := range c.Owners {
		if owner.Origin.Validate() != nil || owner.Origin.Kind != "p2p" || owner.Origin.Thread != "" || owner.Workspace == "" || owner.Target.Node == "" || owner.Target.Provider == "" || owner.Target.Capability == "" || seen[owner.Origin] || !p.ValidChoices(owner.Targets, owner.Target) || !p.ValidWorkspaces(owner.Workspace, owner.Workspaces) {
			return nil, p.ErrInvalid
		}
		seen[owner.Origin] = true
	}
	if os.MkdirAll(c.StateDir, 0700) != nil {
		return nil, p.ErrUnavailable
	}
	info, err := os.Lstat(c.StateDir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrInvalid
	}
	lock, err := os.OpenFile(filepath.Join(c.StateDir, "registry.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, p.ErrUnavailable
	}
	if syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		lock.Close()
		return nil, p.ErrConflict
	}
	s := &Service{config: c, provisioner: native, connector: connector, parents: parents, lock: lock, journal: journal{Version: p.BotManagementVersion, Records: map[string]*record{}}}
	fail := func(err error) (*Service, error) { s.Close(); return nil, err }
	path := filepath.Join(c.StateDir, "registry.json")
	if _, err = os.Lstat(path); err == nil {
		raw, e := privatefile.Read(path)
		if e != nil || json.Unmarshal(raw, &s.journal) != nil || s.journal.Version != p.BotManagementVersion || s.journal.Records == nil || len(s.journal.Records) > c.MaxBots {
			return fail(p.ErrInvalid)
		}
		for id, r := range s.journal.Records {
			if r == nil || r.Bot.ID != "managed-"+id || !p.ValidPeerID(r.Bot.Alias) || r.Bot.Owner.Validate() != nil || id != p.Key(p.Fingerprint(r.Bot.Owner), r.Bot.Alias) || len(r.Bot.Token) < 32 || r.Bot.Session != "bot-"+id || r.Bot.StateDir != filepath.Join(c.StateDir, id) || r.Bot.TokenFile != filepath.Join(c.StateDir, id, "frontend-token") || r.Bot.SecretFile != filepath.Join(c.StateDir, id, "app-secret") {
				return fail(p.ErrInvalid)
			}
			if r.State == "configured" && (r.Bot.Origin == nil || r.Bot.Origin.Validate() != nil || r.Bot.Origin.Frontend != r.Bot.ID || r.Bot.Origin.Platform != r.Bot.Owner.Platform || r.Bot.Origin.App != r.Bot.Credentials.App || r.Bot.Origin.Tenant != r.Bot.Owner.Tenant || r.Bot.Origin.Kind != "p2p" || r.Bot.Origin.Thread != "" || r.Bot.Identity == "" || r.Bot.Credentials.Secret == "") {
				return fail(p.ErrInvalid)
			}
			// A crashed begin may have reached the provider. Never repeat it.
			if len(r.Bot.Conversations) > 64 {
				return fail(p.ErrInvalid)
			}
			seen := map[p.Origin]bool{}
			for _, origin := range r.Bot.Conversations {
				if !validBotConversation(r.Bot, origin) || seen[origin] {
					return fail(p.ErrInvalid)
				}
				seen[origin] = true
			}
			if r.State == "creating" {
				r.State = "unknown"
			}
			if r.Authorization != nil && r.Authorization.State == "creating" {
				r.Authorization.State = "unknown"
			}
		}
	} else if !os.IsNotExist(err) {
		return fail(p.ErrUnavailable)
	}
	if err = s.save(); err != nil {
		return fail(err)
	}
	if err = s.exportAccess(); err != nil {
		return fail(err)
	}
	return s, nil
}
func (s *Service) Close() error {
	if s.lock == nil {
		return nil
	}
	_ = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
	err := s.lock.Close()
	s.lock = nil
	return err
}
func (s *Service) save() error {
	raw, err := json.Marshal(s.journal)
	if err != nil {
		return p.ErrUnavailable
	}
	return privatefile.Write(filepath.Join(s.config.StateDir, "registry.json"), raw)
}
func (s *Service) exportAccess() error {
	b := coordinator.AccessBundle{Version: "hb.access.v1", Credentials: coordinator.Tokens{}, Grants: coordinator.ACL{}}
	for _, r := range s.journal.Records {
		if r.State != "configured" || r.Bot.Origin == nil {
			continue
		}
		owner, ok := s.owner(r.Bot.Owner)
		if !ok || owner.Target != r.Bot.Target || owner.Workspace != r.Bot.Workspace {
			continue
		}
		b.Credentials = append(b.Credentials, coordinator.Credential{Token: r.Bot.Token, ID: r.Bot.ID, Role: "frontend"})
		b.Grants = append(b.Grants, coordinator.Grant{Subject: r.Bot.ID, Origin: *r.Bot.Origin, Target: r.Bot.Target, Workspaces: owner.Workspaces, Workspace: r.Bot.Workspace, Session: r.Bot.Session})
		for _, choice := range owner.Targets {
			b.Grants = append(b.Grants, coordinator.Grant{Subject: r.Bot.ID, Origin: *r.Bot.Origin, Target: choice.Target, Workspaces: choice.Workspaces, Workspace: r.Bot.Workspace, Session: p.ChoiceSession(r.Bot.Session, choice.Target)})
		}
		if owner.ProjectGroups {
			for _, origin := range r.Bot.Conversations {
				if !validBotConversation(r.Bot, origin) {
					return p.ErrForbidden
				}
				session := p.ConversationSession(r.Bot.Session, origin)
				b.Grants = append(b.Grants, coordinator.Grant{Subject: r.Bot.ID, Origin: origin, Target: r.Bot.Target, Workspaces: owner.Workspaces, Workspace: r.Bot.Workspace, Session: session, AllowTopics: true})
				for _, choice := range owner.Targets {
					b.Grants = append(b.Grants, coordinator.Grant{Subject: r.Bot.ID, Origin: origin, Target: choice.Target, Workspaces: choice.Workspaces, Workspace: r.Bot.Workspace, Session: p.ChoiceSession(session, choice.Target), AllowTopics: true})
				}
			}
		}
	}
	sort.Slice(b.Credentials, func(i, j int) bool { return b.Credentials[i].ID < b.Credentials[j].ID })
	sort.Slice(b.Grants, func(i, j int) bool { return b.Grants[i].Subject < b.Grants[j].Subject })
	raw, _ := json.Marshal(b)
	return privatefile.Write(s.config.AccessFile, raw)
}
func (s *Service) owner(origin p.Origin) (Owner, bool) {
	for _, o := range s.config.Owners {
		if o.Origin == origin {
			return o, true
		}
	}
	return Owner{}, false
}
func (s *Service) authorize(ctx context.Context, op p.BotOperation) (Owner, error) {
	owner, ok := s.owner(op.Origin)
	if !ok || op.Version != p.BotManagementVersion || op.Parent == "" || op.Attempt == "" {
		return owner, p.ErrForbidden
	}
	task, err := s.parents.Get(ctx, op.Parent)
	if err != nil || task.ID != op.Parent || task.Attempt != op.Attempt || task.Request.Origin != op.Origin || task.Request.Parent != "" || (task.State != p.Running && task.State != p.Accepted && task.State != p.Dispatching) {
		return owner, p.ErrForbidden
	}
	return owner, nil
}
func (s *Service) Operation(ctx context.Context, op p.BotOperation) ([]p.BotView, error) {
	owner, err := s.authorize(ctx, op)
	if err != nil {
		return nil, err
	}
	if op.Action != "begin" && op.Action != "status" && op.Action != "cancel" && op.Action != "authorize" {
		return nil, p.ErrInvalid
	}
	if (op.Alias == "" && op.Action != "status") || (op.Alias != "" && !p.ValidPeerID(op.Alias)) {
		return nil, p.ErrInvalid
	}
	if op.Action == "authorize" {
		return s.beginAuthorization(ctx, op)
	}
	id := p.Key(p.Fingerprint(op.Origin), op.Alias)
	s.mu.Lock()
	r := s.journal.Records[id]
	if op.Action == "status" {
		views := []p.BotView{}
		for _, entry := range s.journal.Records {
			if entry.Bot.Owner == op.Origin && (op.Alias == "" || entry.Bot.Alias == op.Alias) {
				views = append(views, s.view(entry))
			}
		}
		s.mu.Unlock()
		sort.Slice(views, func(i, j int) bool { return views[i].Alias < views[j].Alias })
		return views, nil
	}
	if op.Action == "cancel" {
		if r == nil {
			s.mu.Unlock()
			return nil, p.ErrNotFound
		}
		if r.State == "configured" {
			s.mu.Unlock()
			return nil, p.ErrConflict
		}
		r.State = "cancelled"
		err = s.save()
		v := s.view(r)
		s.mu.Unlock()
		return []p.BotView{v}, err
	}
	if r != nil {
		if r.State == "pairing_expired" {
			r.Bot.PairCode = p.ID()
			r.Bot.PairExpires = time.Now().Add(24 * time.Hour)
			r.State = "authorized"
			err = s.save()
		}
		v := s.view(r)
		s.mu.Unlock()
		return []p.BotView{v}, err
	}
	if len(s.journal.Records) >= s.config.MaxBots {
		s.mu.Unlock()
		return nil, p.ErrConflict
	}
	// At most one uncompleted enrollment per owner, even across aliases/tasks.
	for _, other := range s.journal.Records {
		if other.Bot.Owner == op.Origin && other.State != "configured" && other.State != "cancelled" && other.State != "denied" {
			s.mu.Unlock()
			return nil, p.ErrConflict
		}
	}
	botDir := filepath.Join(s.config.StateDir, id)
	if os.MkdirAll(botDir, 0700) != nil {
		s.mu.Unlock()
		return nil, p.ErrUnavailable
	}
	r = &record{State: "creating", Bot: port.ManagedBot{ID: "managed-" + id, Alias: op.Alias, Owner: op.Origin, Token: p.ID() + p.ID(), StateDir: botDir, TokenFile: filepath.Join(botDir, "frontend-token"), SecretFile: filepath.Join(botDir, "app-secret"), Target: owner.Target, Workspace: owner.Workspace, Session: "bot-" + id}}
	s.journal.Records[id] = r
	if err = s.save(); err != nil {
		delete(s.journal.Records, id)
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Unlock()
	challenge, beginErr := s.provisioner.Begin(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if beginErr != nil {
		if r.State != "cancelled" {
			r.State = "unknown"
		}
	} else {
		r.Challenge = challenge
		if r.State != "cancelled" {
			r.State = "awaiting_authorization"
			r.NextPoll = time.Now()
		}
	}
	if err = s.save(); err != nil {
		return nil, err
	}
	return []p.BotView{s.view(r)}, nil
}
func (s *Service) view(r *record) p.BotView {
	v := p.BotView{Alias: r.Bot.Alias, State: r.State}
	if r.Authorization != nil {
		a := r.Authorization
		v.Permissions = &p.BotPermissionView{Operation: a.ID, State: a.State, Required: a.Required, Missing: a.Missing, CheckedAt: a.CheckedAt}
		if a.State == "awaiting_authorization" && time.Now().Before(a.Challenge.Expires) {
			v.Permissions.VerificationURL, v.Permissions.Expires = a.Challenge.URL, a.Challenge.Expires
		}
		if a.State == "unknown" || a.State == "app_mismatch" {
			v.Note = "补授权结果待核对；不会重新创建机器人、替换凭据或重置会话。status 会读取原应用的实际权限。"
		}
	}
	if r.State == "awaiting_authorization" {
		v.VerificationURL = r.Challenge.URL
		v.Expires = r.Challenge.Expires
	}
	if r.State == "authorized" || r.State == "pairing" {
		v.PairingCommand = "/pair " + r.Bot.PairCode
		v.PairingExpires = r.Bot.PairExpires
		v.BotURL = s.connector.URL(r.Bot)
		v.Note = "在新机器人的私聊发送配对命令；仅绑定当前租户中的这一条完整来源。应用显示名称在飞书授权页面设置，本地 alias 不会重命名应用。"
	}
	if r.State == "configured" {
		v.BotURL = s.connector.URL(r.Bot)
		v.Connection = s.connector.Connection(r.Bot)
		v.Note += "已保存独立路由与本地执行授权；connection=connected 表示消息通道连接，permissions 单独表示平台权限。群消息权限缺失时，对同一 alias 使用 authorize 获取手机补授权链接。新机器人不继承创建权限。"
	}
	if r.State == "cancelled" {
		v.Note = "仅取消本地接入；不会删除已经在飞书创建的应用。"
	}
	if r.State == "unknown" || r.State == "expired" {
		v.Note = "没有再次发起创建。请先在飞书后台核对是否已有新应用；不能据此认定创建未发生。"
	}
	if r.State == "pairing_expired" {
		v.Note = "应用凭据已保存；对同一 alias 再次 begin 可更新配对码，不会重新创建应用。"
	}
	if r.State == "unsupported" {
		v.Note = "当前只接入飞书应用；检测到其他平台，已停止轮询，没有切换域名或重新创建。"
	}
	return v
}

// Run resumes ceremonies and connections, but never replays a begin. Runtime
// failures are isolated per bot and do not take down the management frontend.
func (s *Service) Run(ctx context.Context) error {
	workers := map[string]context.CancelFunc{}
	done := make(chan string, s.config.MaxBots*2)
	var wg sync.WaitGroup
	defer func() {
		for _, cancel := range workers {
			cancel()
		}
		wg.Wait()
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case id := <-done:
			delete(workers, id)
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return nil
		}
		s.mu.Lock()
		for id, r := range s.journal.Records {
			owner, ok := s.owner(r.Bot.Owner)
			if !ok || owner.Target != r.Bot.Target || owner.Workspace != r.Bot.Workspace {
				if cancel := workers[id]; cancel != nil {
					cancel()
				}
				if cancel := workers["authorization:"+id]; cancel != nil {
					cancel()
				}
				continue
			}
			// Permission checks/polling must not wait for the bot's long-lived
			// ingress Run or pairing worker to return.
			if _, ok := s.connector.(port.BotPermissionReader); ok && r.Bot.Credentials.App != "" && r.State != "cancelled" {
				if r.Authorization == nil {
					r.Authorization = &authorizationRecord{ID: p.ID(), State: "checking"}
				}
				key := "authorization:" + id
				if workers[key] == nil && !time.Now().Before(r.Authorization.NextPoll) {
					r.Authorization.NextPoll = time.Now().Add(30 * time.Second)
					copy := *r
					a := *r.Authorization
					copy.Authorization = &a
					runCtx, cancel := context.WithCancel(ctx)
					workers[key] = cancel
					wg.Add(1)
					go func(id, key string, copy record) {
						defer wg.Done()
						defer cancel()
						s.stepAuthorization(runCtx, id, copy)
						done <- key
					}(id, key, copy)
				}
			}
			if r.State == "cancelled" {
				if cancel := workers[id]; cancel != nil {
					cancel()
				}
				continue
			}
			if _, ok := workers[id]; ok || time.Now().Before(r.NextPoll) {
				continue
			}
			if r.State != "awaiting_authorization" && r.State != "authorized" && r.State != "pairing" && r.State != "configured" {
				continue
			}
			r.NextPoll = time.Now().Add(15 * time.Second)
			runCtx, cancel := context.WithCancel(ctx)
			workers[id] = cancel
			copy := *r
			copy.Bot.Targets = owner.Targets
			copy.Bot.Workspaces = owner.Workspaces
			copy.Bot.Binding = owner.Binding
			copy.Bot.ProjectGroups = owner.ProjectGroups
			wg.Add(1)
			go func(id string, copy record) { defer wg.Done(); defer cancel(); s.step(runCtx, id, copy); done <- id }(id, copy)
		}
		s.mu.Unlock()
	}
}
func (s *Service) step(ctx context.Context, id string, snapshot record) {
	if snapshot.State == "awaiting_authorization" {
		if time.Now().After(snapshot.Challenge.Expires) {
			s.mu.Lock()
			defer s.mu.Unlock()
			r := s.journal.Records[id]
			if r.State == snapshot.State {
				r.State = "expired"
				_ = s.save()
			}
			return
		}
		poll, err := s.provisioner.Poll(ctx, snapshot.Challenge)
		s.mu.Lock()
		defer s.mu.Unlock()
		r := s.journal.Records[id]
		if err != nil {
			return
		}
		if poll.State == "authorized" {
			if poll.Credentials.App == "" || poll.Credentials.Secret == "" {
				return
			}
			// Registration must not attach a second receiver to a management
			// application that is already serving the owner's conversation.
			for _, owner := range s.config.Owners {
				if poll.Credentials.App == owner.Origin.App {
					if r.State != "cancelled" {
						r.State = "unknown"
					}
					_ = s.save()
					return
				}
			}
			for key, other := range s.journal.Records {
				if key != id && other.Bot.Credentials.App == poll.Credentials.App {
					if r.State != "cancelled" {
						r.State = "unknown"
					}
					_ = s.save()
					return
				}
			}
			r.Bot.Credentials = poll.Credentials
			if privatefile.Write(r.Bot.SecretFile, []byte(poll.Credentials.Secret)) != nil || privatefile.Write(r.Bot.TokenFile, []byte(r.Bot.Token)) != nil {
				r.State = "unknown"
				_ = s.save()
				return
			}
			if r.State != "cancelled" {
				r.Bot.PairCode = p.ID()
				r.Bot.PairExpires = time.Now().Add(24 * time.Hour)
				r.State = "authorized"
				r.NextPoll = time.Now()
			}
		} else if r.State != "cancelled" {
			switch poll.State {
			case "denied":
				r.State = "denied"
			case "expired":
				r.State = "expired"
			case "unsupported":
				r.State = "unsupported"
			case "slow_down":
				r.Challenge.Interval = min(60, r.Challenge.Interval+5)
			}
			r.NextPoll = time.Now().Add(time.Duration(r.Challenge.Interval) * time.Second)
		}
		_ = s.save()
		return
	}
	if snapshot.State == "configured" {
		if connector, ok := s.connector.(port.ManagedConversationConnector); ok && snapshot.Bot.ProjectGroups {
			_ = connector.RunWithConversations(ctx, snapshot.Bot, func(ctx context.Context, origin p.Origin) error {
				return s.registerConversation(ctx, id, origin)
			})
			return
		}
		_ = s.connector.Run(ctx, snapshot.Bot)
		return
	}
	if time.Now().After(snapshot.Bot.PairExpires) {
		s.mu.Lock()
		defer s.mu.Unlock()
		r := s.journal.Records[id]
		if r.State == snapshot.State {
			r.State = "pairing_expired"
			_ = s.save()
		}
		return
	}
	identity, err := s.connector.Identity(ctx, snapshot.Bot.Credentials)
	if err != nil {
		return
	}
	s.mu.Lock()
	r := s.journal.Records[id]
	if r.State == "cancelled" {
		s.mu.Unlock()
		return
	}
	r.Bot.Identity = identity
	r.State = "pairing"
	err = s.save()
	snapshot = *r
	s.mu.Unlock()
	if err != nil {
		return
	}
	enrollCtx, cancel := context.WithDeadline(ctx, snapshot.Bot.PairExpires)
	defer cancel()
	_ = s.connector.Enroll(enrollCtx, snapshot.Bot, func(origin p.Origin) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		r := s.journal.Records[id]
		if r.State != "pairing" || time.Now().After(r.Bot.PairExpires) || origin.Validate() != nil || origin.Frontend != r.Bot.ID || origin.Platform != r.Bot.Owner.Platform || origin.App != r.Bot.Credentials.App || origin.Tenant != r.Bot.Owner.Tenant || origin.Kind != "p2p" || origin.Thread != "" {
			return p.ErrForbidden
		}
		r.Bot.Origin = &origin
		r.State = "configured"
		r.NextPoll = time.Now()
		if err := s.save(); err != nil {
			r.State = "pairing"
			r.Bot.Origin = nil
			return err
		}
		if err := s.exportAccess(); err != nil {
			r.State = "pairing"
			r.Bot.Origin = nil
			_ = s.save()
			return err
		}
		r.Bot.PairCode = ""
		return s.save()
	})
}
