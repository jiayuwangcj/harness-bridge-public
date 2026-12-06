package feishu

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/gorilla/websocket"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"github.com/jiayuwangcj/harness-bridge-public/internal/delegation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/delivery"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
	channel "github.com/larksuite/channel-sdk-go"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"github.com/larksuite/oapi-sdk-go/v3/ws"
)

type Route struct {
	DefaultTarget string              `json:"default_target,omitempty"`
	Workspaces    []string            `json:"workspaces,omitempty"`
	Binding       *p.WorkspaceBinding `json:"binding,omitempty"`
	Targets       []p.ExecutionChoice `json:"targets,omitempty"`
	AllowTopics   bool                `json:"allow_topics,omitempty"`
	Origin        p.Origin            `json:"origin"`
	Target        p.Target            `json:"target"`
	Workspace     string              `json:"workspace"`
	Session       string              `json:"session"`
	Continuous    bool                `json:"continuous,omitempty"`
}
type Config struct {
	PendingLimit      int                      `json:"pending_limit,omitempty"`
	ScopePendingLimit int                      `json:"scope_pending_limit,omitempty"`
	ProjectGroups     bool                     `json:"project_groups,omitempty"`
	Artifacts         *ArtifactOptions         `json:"artifacts,omitempty"`
	AgentHandoff      bool                     `json:"agent_handoff,omitempty"`
	ClusterStatus     bool                     `json:"cluster_status,omitempty"`
	SessionPicker     bool                     `json:"session_picker,omitempty"`
	Dialogue          *registry.DialogueConfig `json:"dialogue,omitempty"`
	CardActions       bool                     `json:"card_actions,omitempty"`
	AuthorizationURL  string                   `json:"authorization_url,omitempty"`
	CAFile            string                   `json:"ca_file,omitempty"`
	ID                string                   `json:"id"`
	AppID             string                   `json:"app_id"`
	BotOpenID         string                   `json:"bot_open_id"`
	SecretFile        string                   `json:"secret_file"`
	StateDir          string                   `json:"state_dir"`
	Endpoint          string                   `json:"endpoint"`
	TokenFile         string                   `json:"token_file"`
	Routes            []Route                  `json:"routes"`
	Collaboration     *CollaborationConfig     `json:"collaboration,omitempty"`
	Cards             *CardConfig              `json:"cards,omitempty"`
}

type Reply func(context.Context, string, string, bool, string) error
type Client interface {
	port.TaskClient
	port.DeliveryQueue
}
type Frontend struct {
	preview               previewTransport
	previewActive         sync.Map
	groupSetupActive      sync.Map
	groupPanelLookup      GroupPanelLookup
	projectNodes          sync.Map
	groupPanel            GroupPanelSender
	groupPanelActive      sync.Map
	groupFields           port.ConversationFields
	groupActive           sync.Map
	projectGroups         sync.Map
	conversationRegistrar port.ConversationRegistrar
	artifactStore         *artifact.Store
	artifactSender        port.ArtifactTransport
	artifactActive        sync.Map
	handoffActive         sync.Map
	pluginActive          sync.Map
	selectionSender       SelectionSender
	sessionLocks          sync.Map
	planner               port.DialoguePlanner
	dialogueActive        sync.Map
	dialogueApplying      sync.Map
	receiptActive         sync.Map
	receiptCursor         atomic.Int64
	progressCursor        atomic.Int64
	workspaceBindings     sync.Map
	selections            sync.Map
	status                StatusSender
	topics                sync.Map
	topic                 TopicSender
	resources             ResourceLoader
	history               HistoryLoader
	config                Config
	client                Client
	db                    *sql.DB
	reply                 Reply
	sendLocks             sync.Map
	delegations           *delegation.Service
	diagnostics           *diagnostics
	admissionLocks        sync.Map
}
type quietLogger struct{}

func (quietLogger) Debug(context.Context, ...interface{}) {}
func (quietLogger) Info(context.Context, ...interface{})  {}
func (quietLogger) Warn(context.Context, ...interface{})  {}
func (quietLogger) Error(context.Context, ...interface{}) {}

func ValidAuthorizationURL(raw string) bool {
	if raw == "" {
		return true
	}
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil && !u.ForceQuery && u.RawQuery == "" && u.Fragment == "" && u.RawPath == "" &&
		(u.Path == "" || u.Path == "/" || p.ValidPeerID(strings.Trim(u.Path, "/"))) && !strings.ContainsAny(raw, "()<>\\")
}

func Parse(raw []byte) (Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&c) != nil || c.ID == "" || c.AppID == "" || c.BotOpenID == "" || !filepath.IsAbs(c.StateDir) || len(c.Routes) == 0 {
		return c, p.ErrInvalid
	}
	if !ValidAuthorizationURL(c.AuthorizationURL) {
		return c, p.ErrInvalid
	}
	seen := map[p.Origin]bool{}
	for _, r := range c.Routes {
		if r.Origin.Validate() != nil || r.Origin.Frontend != c.ID || r.Origin.Platform != "feishu" || r.Origin.App != c.AppID || (r.Origin.Kind != "p2p" && r.Origin.Kind != "group") || r.Workspace == "" || r.Session == "" || r.Target.Node == "" || r.Target.Provider == "" || r.Target.Capability == "" || seen[r.Origin] || !p.ValidChoices(r.Targets, r.Target) || !p.ValidWorkspaces(r.Workspace, r.Workspaces) || !validRouteBindings(r) || r.AllowTopics && (r.Origin.Kind != "group" || r.Origin.Thread != "") {
			return c, p.ErrInvalid
		}
		if r.DefaultTarget != "" && r.DefaultTarget != "default" {
			found := false
			for _, target := range r.Targets {
				found = found || target.ID == r.DefaultTarget
			}
			if !found {
				return c, p.ErrInvalid
			}
		}
		seen[r.Origin] = true
	}
	if c.Collaboration != nil && c.Collaboration.validate(c) != nil {
		return c, p.ErrInvalid
	}
	if c.Cards != nil && c.Cards.validate() != nil {
		return c, p.ErrInvalid
	}
	if c.Artifacts != nil && !c.Artifacts.Native && !c.Artifacts.ExternalLinks {
		return c, p.ErrInvalid
	}
	return c, nil
}
func New(raw []byte) (port.Frontend, error) {
	return NewWithDialogue(raw, nil)
}
func NewWithDialogue(raw []byte, factories registry.DialogueFactories) (port.Frontend, error) {
	c, err := Parse(raw)
	if err != nil {
		return nil, err
	}
	planner, err := factories.Build(c.Dialogue)
	if err != nil {
		return nil, err
	}
	secret, err := privatefile.Read(c.SecretFile)
	if err != nil {
		return nil, err
	}
	token, err := privatefile.Read(c.TokenFile)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(string(secret)) == "" || len(strings.TrimSpace(string(token))) < 32 {
		return nil, p.ErrInvalid
	}
	remote, err := client.New(c.Endpoint, strings.TrimSpace(string(token)), c.CAFile)
	if err != nil {
		return nil, err
	}
	ch, err := channel.New(c.AppID, strings.TrimSpace(string(secret)), channel.WithLogger(quietLogger{}), channel.WithReqTimeout(15*time.Second),
		channel.WithHTTPClient(&http.Client{Timeout: 15 * time.Second, Transport: peerRoundTripper{base: http.DefaultTransport}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}),
		channel.WithPolicyConfig(channel.PolicyConfig{DMMode: "disabled", GroupAllowlist: []string{}}))
	if err != nil {
		return nil, p.ErrUnavailable
	}
	media := lark.NewClient(c.AppID, strings.TrimSpace(string(secret)), lark.WithLogger(quietLogger{}), lark.WithReqTimeout(90*time.Second), lark.WithHttpClient(&http.Client{Timeout: 90 * time.Second, Transport: artifactRoundTripper{base: http.DefaultTransport}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}))
	groups := lark.NewClient(c.AppID, strings.TrimSpace(string(secret)), lark.WithLogger(quietLogger{}), lark.WithReqTimeout(10*time.Second), lark.WithHttpClient(&http.Client{Timeout: 10 * time.Second, Transport: groupRoundTripper{base: http.DefaultTransport}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}))
	streams := lark.NewClient(c.AppID, strings.TrimSpace(string(secret)), lark.WithLogger(quietLogger{}), lark.WithReqTimeout(5*time.Second), lark.WithHttpClient(&http.Client{Timeout: 5 * time.Second, Transport: streamRoundTripper{base: http.DefaultTransport}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}))
	return &runner{preview: streamTransport{create: streams.Cardkit.V1.Card.Create, content: streams.Cardkit.V1.CardElement.Content, settings: streams.Cardkit.V1.Card.Settings, send: streams.Im.Message.Reply}, groupPanelLookup: groupPanelLookup(groups, c.AppID, c.BotOpenID), groupPanel: groupPanelSender(ch.RawClient().Im.Message.Reply, ch.RawClient().Im.Message.Patch, ch.RawClient().Im.Message.Create), groupFields: groupFields{api: groups, bot: c.BotOpenID}, artifactSender: artifactSender{image: media.Im.Image.Create, file: media.Im.File.Create, send: media.Im.Message.Reply}, selectionSender: selectionSender(ch.RawClient().Im.Message.Reply, ch.RawClient().Im.Message.Patch), planner: planner, config: c, secret: strings.TrimSpace(string(secret)), client: remote, reply: replyTransport(ch.RawClient().Im.Message.Reply), peerSender: peerSender{send: ch.RawClient().Im.Message.Reply}, cardSender: cardSender{send: ch.RawClient().Im.Message.Reply, patch: ch.RawClient().Im.Message.Patch}, resources: resourceLoader(ch.RawClient().Im.MessageResource.Get), topic: topicSender(ch.RawClient().Im.Message.Reply), history: historyLoader(ch.RawClient().Im.Message.List), status: statusSender(ch.RawClient().Im.Message.Reply, ch.RawClient().Im.Message.Patch, c.CardActions)}, nil
}

type sdkReply func(context.Context, *im.ReplyMessageReq, ...larkcore.RequestOptionFunc) (*im.ReplyMessageResp, error)

func replyTransport(send sdkReply) Reply {
	return func(ctx context.Context, to, uuid string, thread bool, content string) error {
		req := im.NewReplyMessageReqBuilder().MessageId(to).Body(im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(content).Uuid(uuid).ReplyInThread(thread).Build()).Build()
		response, err := send(ctx, req)
		if err != nil {
			return safeChannelError(err)
		}
		if response != nil && !response.Success() {
			return safeChannelError(&response.CodeError)
		}
		if err != nil || response == nil || !response.Success() || response.Data == nil || response.Data.MessageId == nil || *response.Data.MessageId == "" {
			return p.ErrUnavailable
		}
		return nil
	}
}

func safeChannelError(err error) error {
	var code *larkcore.CodeError
	if errors.As(err, &code) {
		return &sendError{Code: code.Code, MissingImageKey: code.Code == 230099 && strings.Contains(strings.ToLower(code.Msg), "no imagekey"), Classification: string(channel.ClassifyError(err).Code)}
	}
	return fmt.Errorf("%w: feishu_%s", p.ErrUnavailable, channel.ClassifyError(err).Code)
}

type runner struct {
	preview               previewTransport
	groupOperationBinder  func(port.ConversationGroups) func()
	groupPanelLookup      GroupPanelLookup
	groupPanel            GroupPanelSender
	groupFields           port.ConversationFields
	conversationRegistrar port.ConversationRegistrar
	artifactSender        port.ArtifactTransport
	selectionSender       SelectionSender
	planner               port.DialoguePlanner
	status                StatusSender
	topic                 TopicSender
	resources             ResourceLoader
	history               HistoryLoader
	config                Config
	secret                string
	client                Client
	reply                 Reply
	peerSender            port.PeerTransport
	cardSender            port.CardTransport
}

func (r *runner) ID() string { return r.config.ID }

func (r *runner) Run(ctx context.Context) error {
	f, err := OpenWithPlanner(ctx, r.config, r.client, r.reply, r.planner)
	if err != nil {
		return err
	}
	defer f.Close()
	f.selectionSender = r.selectionSender
	f.resources = r.resources
	f.history = r.history
	f.topic = r.topic
	f.status = r.status
	f.preview = r.preview
	f.artifactSender = r.artifactSender
	f.conversationRegistrar = r.conversationRegistrar
	f.groupFields = r.groupFields
	f.groupPanel = r.groupPanel
	f.groupPanelLookup = r.groupPanelLookup
	if r.groupOperationBinder != nil {
		unbind := r.groupOperationBinder(f.nativeGroups())
		defer unbind()
	}
	if r.config.Collaboration != nil {
		if err := f.enableCollaboration(ctx, *r.config.Collaboration, r.peerSender); err != nil {
			return err
		}
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if r.config.Cards != nil {
		stop, err := f.serveCards(runCtx, cancel, *r.config.Cards, r.cardSender)
		if err != nil {
			return err
		}
		defer stop()
	}
	if r.config.Collaboration != nil {
		stop, err := f.serveCollaboration(runCtx, cancel, *r.config.Collaboration)
		if err != nil {
			return err
		}
		defer stop()
	}
	connection := &connectionFile{directory: r.config.StateDir}
	defer func() { _ = connection.Write("stopped", 0) }()
	if err := connection.Write("starting", 0); err != nil {
		return p.ErrUnavailable
	}
	if err := verifyChannelIdentity(ctx, r.config, r.secret); err != nil {
		return err
	}
	failures := make(chan error, 1)
	update := func(state string, code int) {
		if err := connection.Write(state, code); err != nil {
			select {
			case failures <- p.ErrUnavailable:
			default:
			}
			cancel()
		}
	}
	dispatcher := dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(f.Accept).OnP2CardActionTrigger(f.AcceptCard).OnP2ChatMemberBotAddedV1(f.acceptGroupAdded)
	dispatcher.Config.Logger = quietLogger{}
	socket := ws.NewClient(r.config.AppID, r.secret, ws.WithEventHandler(dispatcher), ws.WithLogger(quietLogger{}),
		ws.WithHttpClient(&http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}),
		ws.WithWebSocketDialer(&websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: 15 * time.Second}),
		ws.WithOnReady(func() { update("connected", 0) }), ws.WithOnReconnected(func() { update("connected", 0) }),
		ws.WithOnReconnecting(func() { update("reconnecting", 0) }), ws.WithOnDisconnected(func() { update("disconnected", 0) }),
		ws.WithOnError(func(err error) {
			code := 0
			var client *ws.ClientError
			var server *ws.ServerError
			if errors.As(err, &client) {
				code = client.Code
			}
			if errors.As(err, &server) {
				code = server.Code
			}
			update("connection_error", code)
		}),
	)
	done := make(chan error, 1)
	go func() { done <- socket.Start(runCtx); cancel() }()
	var workers sync.WaitGroup
	operations := []struct {
		name string
		once func(context.Context) error
	}{{"stream", f.StreamsOnce}, {"artifacts", f.ArtifactsOnce}, {"artifacts", f.ArtifactsOnce}, {"plugins", f.PluginsOnce}, {"plugins", f.PluginsOnce}, {"plugins", f.PluginsOnce}, {"submit", f.SubmitOnce}, {"control", f.ordinaryControlsOnce}, {"task_control", f.urgentControlsOnce}, {"models", f.ModelsOnce}, {"delivery", f.DeliverOnce}, {"receipt", f.backgroundReceiptOnce}, {"progress", f.ProgressOnce}, {"supplement_ui", f.SupplementUIOnce}, {"supplement_choice", f.SupplementOnce}}
	operations = append(operations, struct {
		name string
		once func(context.Context) error
	}{"attention", f.AttentionOnce})
	for range 3 {
		operations = append(operations, struct {
			name string
			once func(context.Context) error
		}{"receipt", f.backgroundReceiptOnce})
	}
	if f.config.ProjectGroups {
		operations = append(operations, struct {
			name string
			once func(context.Context) error
		}{"group_setup", f.GroupSetupsOnce}, struct {
			name string
			once func(context.Context) error
		}{"group_setup", f.GroupSetupsOnce}, struct {
			name string
			once func(context.Context) error
		}{"group_inputs", f.GroupInputsOnce})
		operations = append(operations, struct {
			name string
			once func(context.Context) error
		}{"group_panels", f.GroupPanelsOnce})
		for range 2 {
			operations = append(operations, struct {
				name string
				once func(context.Context) error
			}{"groups", f.GroupsOnce})
		}
	}
	if f.config.SessionPicker {
		operations = append(operations, struct {
			name string
			once func(context.Context) error
		}{"session_ui", f.SessionUIOnce}, struct {
			name string
			once func(context.Context) error
		}{"session_choice", f.SessionChoiceOnce})
	}
	if f.config.AgentHandoff {
		operations = append(operations, struct {
			name string
			once func(context.Context) error
		}{"handoff", f.HandoffOnce})
	}
	if f.planner != nil {
		for range 4 {
			operations = append(operations, struct {
				name string
				once func(context.Context) error
			}{"dialogue", f.DialogueOnce})
		}
	}
	if f.delegations != nil {
		operations = append(operations, struct {
			name string
			once func(context.Context) error
		}{"delegation", f.delegations.DispatchOnce})
	}
	for _, operation := range operations {
		workers.Go(func() {
			delay := 250 * time.Millisecond
			failures := 0
			for {
				select {
				case <-runCtx.Done():
					return
				case <-time.After(delay):
					err := f.runOperation(runCtx, operation.name, operation.once)
					f.diagnostics.record(operation.name, err)
					if err != nil {
						failures++
						delay = time.Second * time.Duration(1<<min(failures-1, 5))
						var isolated *receiptSendError
						var ingressIssue *inputOperationError
						if errors.As(err, &isolated) || errors.As(err, &ingressIssue) {
							failures = 0
							delay = 250 * time.Millisecond
						}
					} else {
						failures = 0
						delay = 250 * time.Millisecond
					}
				}
			}
		})
	}
	workers.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				_ = f.diagnostics.write()
				return
			case <-ticker.C:
				_ = f.diagnostics.write()
			}
		}
	})
	<-runCtx.Done()
	socket.Close()
	err = <-done
	workers.Wait()
	select {
	case failure := <-failures:
		return failure
	default:
	}
	if ctx.Err() != nil {
		return nil
	}
	if err == nil {
		return p.ErrUnavailable
	}
	return p.ErrUnavailable
}
func Open(ctx context.Context, c Config, remote Client, reply Reply) (*Frontend, error) {
	return OpenWithPlanner(ctx, c, remote, reply, nil)
}

func OpenWithPlanner(ctx context.Context, c Config, remote Client, reply Reply, planner port.DialoguePlanner) (*Frontend, error) {
	if c.PendingLimit < 0 || c.PendingLimit > 100000 || c.ScopePendingLimit < 0 || c.ScopePendingLimit > 100000 {
		return nil, p.ErrInvalid
	}
	db, err := drivers.SQLite(ctx, filepath.Join(c.StateDir, "feishu.sqlite"))
	if err != nil {
		return nil, err
	}
	_, err = db.ExecContext(ctx, `PRAGMA locking_mode=EXCLUSIVE;
 CREATE TABLE IF NOT EXISTS hb_feishu_ingress(id TEXT PRIMARY KEY,kind TEXT NOT NULL,data TEXT NOT NULL,task_id TEXT NOT NULL DEFAULT '',done INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS hb_feishu_receipts(id TEXT PRIMARY KEY,message TEXT NOT NULL,thread INTEGER NOT NULL,text TEXT NOT NULL,request TEXT NOT NULL,done INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS hb_feishu_sent(id TEXT PRIMARY KEY,fingerprint TEXT NOT NULL,first_attempt INTEGER NOT NULL,sent INTEGER NOT NULL DEFAULT 0,render_version INTEGER NOT NULL DEFAULT 0);
 CREATE TABLE IF NOT EXISTS hb_feishu_render_repairs(id TEXT PRIMARY KEY,old_fingerprint TEXT NOT NULL,new_fingerprint TEXT NOT NULL,reason TEXT NOT NULL,created INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS hb_feishu_admission_attempts(id TEXT PRIMARY KEY);`)
	if err != nil {
		db.Close()
		return nil, err
	}
	rows, err := db.QueryContext(ctx, "PRAGMA table_info(hb_feishu_sent)")
	if err != nil {
		db.Close()
		return nil, err
	}
	found := false
	for rows.Next() {
		var cid, notnull, pk int
		var name, kind string
		var defaultValue any
		if err = rows.Scan(&cid, &name, &kind, &notnull, &defaultValue, &pk); err != nil {
			break
		}
		found = found || name == "render_version"
	}
	if e := rows.Err(); err == nil {
		err = e
	}
	rows.Close()
	if err == nil && !found {
		_, err = db.ExecContext(ctx, "ALTER TABLE hb_feishu_sent ADD COLUMN render_version INTEGER NOT NULL DEFAULT 0")
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	f := &Frontend{planner: planner, config: c, client: remote, db: db, reply: reply, diagnostics: newDiagnostics(c.StateDir)}
	if err = f.openPresentation(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if _, err = db.ExecContext(ctx, `UPDATE hb_feishu_receipts SET done=?
		WHERE done=0 AND id GLOB 'diagnostic:*' AND instr(text, ?) > 0`, receiptSuppressed, "\n诊断："+legacySilenceDiagnostic+"\n"); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openDialogue(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openAttention(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openTopics(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openTargets(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openHandoffs(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openWorkspaceBindings(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openProjectGroups(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openGroupOperations(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openGroupPanels(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openGroupSetups(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openGroupMessages(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openSupplements(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openSessionPicker(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openStreams(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openStatus(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openArtifacts(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openNoticeActions(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = f.openModelChoices(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return f, nil
}
func (f *Frontend) Close() error { return f.db.Close() }
func (f *Frontend) authorized(request p.Request) bool {
	r := f.baseRoute(request.Origin)
	if r == nil {
		return false
	}
	return f.authorizedWorkspace(*r, request)
}
func (f *Frontend) discard(ctx context.Context, id string) error {
	_, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=?", id)
	return err
}
func value(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func messageThread(m *im.EventMessage) string {
	if thread := value(m.ThreadId); thread != "" {
		return thread
	}
	return ""
}

type Inbound struct {
	Notice            string                   `json:"notice,omitempty"`
	NoticeChoice      int                      `json:"notice_choice,omitempty"`
	UnboundOnboarding bool                     `json:"unbound_onboarding,omitempty"`
	Management        bool                     `json:"management,omitempty"`
	Planned           bool                     `json:"planned,omitempty"`
	ControlTargets    map[string]controlTarget `json:"control_targets,omitempty"`
	Supplement        string                   `json:"supplement,omitempty"`
	QueueApproval     string                   `json:"queue_approval,omitempty"`
	Silent            bool                     `json:"silent,omitempty"`
	History           *HistoryRequest          `json:"history,omitempty"`
	Created           int64                    `json:"created,omitempty"`
	Resources         []Resource               `json:"resources,omitempty"`
	Request           p.Request                `json:"request"`
	Text              string                   `json:"text"`
	Message           string                   `json:"message"`
	Command           string                   `json:"command,omitempty"`
	Task              string                   `json:"task,omitempty"`
	Argument          string                   `json:"argument,omitempty"`
}

func (f *Frontend) Normalize(e *im.P2MessageReceiveV1) (Inbound, error) {
	var in Inbound
	if e == nil || e.EventV2Base == nil || e.EventV2Base.Header == nil || e.EventV2Base.Header.AppID != f.config.AppID || e.Event == nil || e.Event.Sender == nil || e.Event.Message == nil {
		return in, p.ErrForbidden
	}
	s, m := e.Event.Sender, e.Event.Message
	if s.SenderId == nil || value(s.SenderType) != "user" || value(s.SenderId.OpenId) == "" || e.EventV2Base.Header.TenantKey == "" || (value(s.TenantKey) != "" && value(s.TenantKey) != e.EventV2Base.Header.TenantKey) {
		return in, p.ErrForbidden
	}
	thread := messageThread(m)
	origin := p.Origin{Frontend: f.config.ID, Platform: "feishu", App: f.config.AppID, Tenant: e.EventV2Base.Header.TenantKey, Kind: value(m.ChatType), Chat: value(m.ChatId), Thread: thread, Actor: value(s.SenderId.OpenId)}
	route := f.route(origin)
	if route == nil || value(m.MessageId) == "" || origin.Validate() != nil {
		return in, p.ErrForbidden
	}
	_, project := f.projectGroup(origin)
	addressed := project || origin.Kind == "p2p" || (thread != "" && route.Continuous)
	text := ""
	if value(m.MessageType) == "text" {
		var content struct {
			Text string `json:"text"`
		}
		if json.Unmarshal([]byte(value(m.Content)), &content) != nil {
			return in, p.ErrInvalid
		}
		text = content.Text
	}
	for _, mention := range m.Mentions {
		if mention != nil && mention.Id != nil && value(mention.Id.OpenId) == f.config.BotOpenID {
			addressed = true
			if key := value(mention.Key); key != "" {
				text = strings.ReplaceAll(text, key, "")
			}
		}
	}
	if !addressed {
		return in, p.ErrForbidden
	}
	text = strings.TrimSpace(text)
	in = Inbound{Request: p.Request{Version: p.Version, RequestID: value(m.MessageId), Origin: origin, Target: route.Target, Workspace: route.Workspace, Session: route.Session}, Message: value(m.MessageId), Text: text}
	if route.Binding != nil {
		in.Request.WorkspacePath = route.Binding.Path
	}
	if value(m.MessageType) == "image" || value(m.MessageType) == "file" {
		var content struct {
			ImageKey string `json:"image_key"`
			FileKey  string `json:"file_key"`
			Name     string `json:"file_name"`
		}
		if json.Unmarshal([]byte(value(m.Content)), &content) != nil {
			return in, p.ErrInvalid
		}
		r := Resource{Kind: value(m.MessageType), Key: content.FileKey, Name: content.Name}
		if r.Kind == "image" {
			r.Key = content.ImageKey
		}
		if r.Key == "" || len(r.Key) > 256 || len(r.Name) > 1024 {
			return in, p.ErrInvalid
		}
		in.Resources = []Resource{r}
		in.Text = "用户发送了附件，请根据完整附件内容处理。"
		in.Request.Input, _ = json.Marshal(map[string]string{"text": in.Text})
		return in, nil
	}
	if value(m.MessageType) != "text" {
		in.Command = "unsupported"
		return in, nil
	}
	fields := strings.Fields(text)
	if history, recognized := parseHistory(text); recognized {
		if history == nil {
			return in, p.ErrInvalid
		}
		in.History = history
		in.Created, _ = strconv.ParseInt(value(m.CreateTime), 10, 64)
		in.Request.Input, _ = json.Marshal(map[string]string{"text": text})
		return in, nil
	}
	if len(fields) > 0 && strings.HasPrefix(fields[0], "/") {
		if command := canonicalAgentCommand(fields[0]); agentCommands[command] {
			in.Command = command
			if len(fields) > 1 {
				in.Task = fields[1]
			}
			if len(fields) > 2 {
				in.Argument = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(strings.TrimPrefix(text, fields[0])), fields[1]))
			}
		} else {
			in.Management = true
			text = strings.TrimSpace(strings.TrimPrefix(text, "/"))
			in.Text = text
		}
	}
	if text == "" && in.Command == "" && !in.Management {
		return in, p.ErrInvalid
	}
	if in.Command == "" && !in.Management && f.planner != nil {
		if route := f.route(in.Request.Origin); route != nil && route.Binding == nil {
			in.Management = true
			in.UnboundOnboarding = true
		}
	}
	in.Request.Input, _ = json.Marshal(map[string]string{"text": text})
	if in.Command == "" && in.Request.Validate() != nil {
		return in, p.ErrInvalid
	}
	return in, nil
}
func (f *Frontend) Accept(ctx context.Context, e *im.P2MessageReceiveV1) error {
	if err := f.observeGroupMessage(ctx, e); err != nil {
		return err
	}
	if f.delegations != nil && e != nil && e.Event != nil && e.Event.Sender != nil && value(e.Event.Sender.SenderType) == "bot" {
		err := f.acceptPeerReply(ctx, e)
		if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrInvalid) || errors.Is(err, p.ErrUnsupported) {
			return nil
		}
		return err
	}
	if err := f.admitProjectGroup(ctx, e); err != nil && !errors.Is(err, p.ErrForbidden) {
		return p.ErrUnavailable
	}
	if err := f.observeGroupMessage(ctx, e); err != nil {
		return err
	}
	in, err := f.Normalize(e)
	if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrInvalid) {
		f.diagnostics.record("ingress_rejected", err)
		return nil
	}
	if err != nil {
		return p.ErrUnavailable
	}
	raw, _ := json.Marshal(in)
	kind := "submit"
	if in.Management {
		kind = "dialogue"
		if f.planner == nil || in.Text == "" {
			kind = "control"
		}
	}
	if in.UnboundOnboarding {
		if _, ok := f.projectGroup(in.Request.Origin); ok {
			kind = "group_input"
		}
	}
	if in.Command != "" {
		kind = "control"
	}
	if in.Command == "/model" || in.Command == "/models" {
		kind = "model_control"
	}
	if in.Command == "/plugins" {
		kind = "plugin_control"
	}
	if in.Command == "/group" {
		kind = "group_control"
	}
	id := p.Key(in.Request.Origin.App, in.Request.Origin.Tenant, in.Message)
	err = f.acceptInput(ctx, id, kind, string(raw))
	if err != nil {
		f.diagnostics.record("ingress_persist_failed", p.ErrUnavailable)
		return p.ErrUnavailable
	}
	f.diagnostics.record("ingress_accepted", nil)
	return nil
}
func (f *Frontend) pending(ctx context.Context, kind string) (string, Inbound, string, error) {
	storageKind, extra := kind, ""
	if kind == "urgent_control" || kind == "ordinary_control" {
		storageKind = "control"
		extra = " AND json_extract(data,'$.command') IN ('/stop','/cancel','/resume','/steer','/append')"
		if kind == "ordinary_control" {
			extra = " AND COALESCE(json_extract(data,'$.command'),'') NOT IN ('/stop','/cancel','/resume','/steer','/append')"
		}
	}
	rows, e := f.db.QueryContext(ctx, "SELECT id,data,task_id FROM hb_feishu_ingress WHERE kind=?"+extra+" AND done=0 AND NOT EXISTS(SELECT 1 FROM hb_feishu_ingress_issues e WHERE e.id=hb_feishu_ingress.id AND e.retry_after>?) ORDER BY rowid LIMIT 128", storageKind, time.Now().UnixMilli())
	if e != nil {
		return "", Inbound{}, "", e
	}
	type item struct{ id, raw, task string }
	var all []item
	for rows.Next() {
		var v item
		if e = rows.Scan(&v.id, &v.raw, &v.task); e != nil {
			rows.Close()
			return "", Inbound{}, "", e
		}
		all = append(all, v)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return "", Inbound{}, "", e
	}
	for _, v := range all {
		var in Inbound
		if json.Unmarshal([]byte(v.raw), &in) != nil {
			return "", in, "", p.ErrInvalid
		}
		if kind == "group_input" && f.baseRoute(in.Request.Origin) != nil {
			var state string
			if e := f.db.QueryRowContext(ctx, "SELECT state FROM hb_feishu_group_setups WHERE scope=?", p.Fingerprint(groupRoot(in.Request.Origin))).Scan(&state); e != nil {
				return "", in, "", e
			}
			if state == "pending" {
				continue
			}
		}
		if kind == "submit" && v.task == "" {
			if waiting, e := f.sessionWaiting(ctx, in); e != nil {
				return "", in, "", e
			} else if waiting {
				continue
			}
		}
		if kind == "submit" || bindingCommand(in.Command) {
			blocked, e := f.ingressBarrier(ctx, v.id, in, kind == "submit")
			if e != nil {
				return "", in, "", e
			}
			if blocked {
				continue
			}
		}
		if attempt, ok := ctx.Value(operationAttemptKey{}).(*operationAttempt); ok {
			attempt.set(v.id, in)
		}
		return v.id, in, v.task, nil
	}
	return "", Inbound{}, "", nil
}
func (f *Frontend) finish(ctx context.Context, id string, in Inbound, text string) error {
	return f.finishAs(ctx, id, in, text, sourceSystem)
}

func (f *Frontend) finishAs(ctx context.Context, id string, in Inbound, text string, source messageSource) error {
	if receipt, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
		receipt.Text = text
		return nil
	}
	return f.finishReplies(ctx, id, in, []replyMessage{{Text: text, Source: source}})
}

func (f *Frontend) finishReplies(ctx context.Context, id string, in Inbound, replies []replyMessage) error {
	if in.Silent {
		return f.discard(ctx, id)
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var withdrawn bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_dialogue WHERE id=? AND state='withdrawn')", id).Scan(&withdrawn); err != nil {
		return err
	}
	if withdrawn {
		return nil
	}
	raw, _ := json.Marshal(in.Request)
	receiptID := id
	if ctx.Value(supplementReceiptKey{}) == true {
		receiptID = "supplement:" + id
	}
	if ctx.Value(recoveryReceiptKey{}) == true {
		receiptID = "recovery:" + id
	}
	for index, reply := range replies {
		if _, err = reply.Source.renderVersion(); err != nil {
			return err
		}
		key := receiptID
		if index > 0 {
			key += ":" + fmt.Sprint(index)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_receipts(id,message,thread,text,request,source) VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING", key, in.Message, in.Request.Origin.Thread != "", reply.Text, string(raw), reply.Source); err != nil {
			return err
		}
		if err = f.freezeNotice(ctx, tx, key, id, in, reply); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=?", id); err != nil {
		return err
	}
	return tx.Commit()
}
func (f *Frontend) ReceiptOnce(ctx context.Context) error { return f.receiptOnce(ctx, nil) }
func (f *Frontend) receiptOnce(ctx context.Context, origin *p.Origin) error {
	query := "SELECT rowid,id,message,thread,text,request,source FROM hb_feishu_receipts WHERE done=0"
	var args []any
	background := ctx.Value(backgroundReceiptKey{}) == true
	if background {
		query += " AND NOT EXISTS(SELECT 1 FROM hb_feishu_reply_retries r WHERE r.id=hb_feishu_receipts.id AND r.retry_after>?)"
		args = append(args, time.Now().UnixMilli())
	}
	if origin != nil {
		query += " AND json_extract(request,'$.origin')=json(?)"
		raw, _ := json.Marshal(origin)
		args = append(args, string(raw))
	}
	query += " ORDER BY "
	if origin == nil {
		query += "CASE WHEN rowid>? THEN 0 ELSE 1 END,"
		args = append(args, f.receiptCursor.Load())
	}
	query += "CASE WHEN id LIKE 'recovery:%' THEN 0 ELSE 1 END,rowid LIMIT 128"
	rows, e := f.db.QueryContext(ctx, query, args...)
	if e != nil {
		return e
	}
	type item struct {
		row               int64
		id, to, text, raw string
		thread            bool
		source            messageSource
	}
	var list []item
	for rows.Next() {
		var v item
		if e = rows.Scan(&v.row, &v.id, &v.to, &v.thread, &v.text, &v.raw, &v.source); e != nil {
			rows.Close()
			return e
		}
		list = append(list, v)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	if origin == nil {
		if len(list) == 0 {
			f.receiptCursor.Store(0)
		} else {
			f.receiptCursor.Store(list[len(list)-1].row)
		}
	}
	claimed := map[string]bool{}
	blocked := map[string]bool{}
	defer func() {
		for key, owned := range claimed {
			if owned {
				f.receiptActive.Delete(key)
			}
		}
	}()
	var first error
	for _, v := range list {
		var request p.Request
		if json.Unmarshal([]byte(v.raw), &request) != nil {
			return p.ErrInvalid
		}
		key := p.Key(p.Fingerprint(request.Origin), v.to)
		if strings.HasPrefix(v.id, "attention:") {
			key = "attention:" + key
		}
		if owned, seen := claimed[key]; !seen {
			_, busy := f.receiptActive.LoadOrStore(key, true)
			claimed[key] = !busy
			if busy {
				continue
			}
		} else if !owned {
			continue
		}
		if blocked[key] {
			continue
		}
		if strings.HasPrefix(v.id, "attention:") {
			visible, err := f.inputResponded(ctx, v.to, request.Origin)
			if err != nil {
				return err
			}
			if visible {
				if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_receipts SET done=1 WHERE id=?", v.id); err != nil {
					return err
				}
				continue
			}
		}
		if !strings.HasPrefix(v.id, "attention:") {
			var earlier bool
			if e = f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_receipts WHERE done=0 AND message=? AND request=? AND rowid<? AND id NOT LIKE 'attention:%')", v.to, v.raw, v.row).Scan(&earlier); e != nil {
				return e
			}
			if earlier {
				continue
			}
		}
		if f.authorized(request) {
			var handled bool
			handled, e = f.sendNotice(ctx, v.id, v.to, v.thread)
			if e == nil && !handled {
				e = f.sendFrom(ctx, "receipt:"+v.id, v.to, v.thread, v.text, v.source)
			}
			if e != nil {
				if background {
					if err := f.deferReceipt(ctx, v.id); err != nil {
						return err
					}
				}
				if first == nil {
					first = &receiptSendError{cause: e}
				}
				blocked[key] = true
				continue
			}
		}
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_receipts SET done=1 WHERE id=?", v.id); e != nil {
			if first == nil {
				first = e
			}
			blocked[key] = true
		} else if _, e = f.db.ExecContext(ctx, "DELETE FROM hb_feishu_reply_retries WHERE id=?", v.id); e != nil {
			return e
		}
	}
	return first
}
func (f *Frontend) SubmitOnce(ctx context.Context) error {
	id, in, task, err := f.pending(ctx, "submit")
	if err != nil || id == "" {
		return err
	}
	lock := f.admissionLock(in.Request.Origin)
	if !lock.TryLock() {
		return nil
	}
	defer lock.Unlock()
	var done bool
	if err = f.db.QueryRowContext(ctx, "SELECT done FROM hb_feishu_ingress WHERE id=?", id).Scan(&done); err != nil || done {
		return err
	}
	if !f.authorized(in.Request) {
		return f.discard(ctx, id)
	}
	if task == "" {
		if busy, e := f.handoffPending(ctx, in.Request.Origin); e != nil || busy {
			return e
		}
		var attempted bool
		if err = f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_admission_attempts WHERE id=?)", id).Scan(&attempted); err != nil {
			return err
		}
		if blocked, e := f.ingressBarrier(ctx, id, in, true); e != nil || blocked {
			return e
		}
		if route := f.route(in.Request.Origin); route != nil && !attempted {
			if in.Planned && !f.dialogueScopeCurrent(in) {
				return f.reject(ctx, id, in, "规划后执行目标或工作目录已变化，原请求未入队。可用 / 开头说明正确目标；不会自动改投其他目录。")
			}
			applyWorkspaceRoute(&in, *route)
		}
		if in.Request.WorkspacePath == "" {
			return f.unboundNotice(ctx, id, in)
		}
		if !attempted {
			if !compactInput(in.Request.Input) {
				if f.config.CardActions && len(in.Resources) == 0 && in.History == nil {
					if handled, e := f.offerSupplement(ctx, id, in); e != nil || handled {
						return e
					}
				}
				if waiting, e := f.ensureSessionSelection(ctx, id, in, false); e != nil || waiting {
					return e
				}
				if in.History != nil {
					if f.history == nil {
						return f.reject(ctx, id, in, "当前入口未接入历史读取，未提交任务。")
					}
					text, e := f.history(ctx, in)
					if e != nil {
						if errors.Is(e, p.ErrForbidden) || errors.Is(e, p.ErrInvalid) {
							return f.reject(ctx, id, in, "历史未提交：权限不足、消息时间不可核对，或超出读取上限。")
						}
						return e
					}
					in.Request.Input, _ = json.Marshal(map[string]string{"text": text})
				}
				if err = f.prepareResources(ctx, id, &in); err != nil {
					if errors.Is(err, p.ErrUnsupported) || errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrInvalid) {
						return f.reject(ctx, id, in, "附件未提交给模型：当前节点未支持此资源、权限不足，或文件超过 20 MiB/格式不受支持。没有仅提交文字代替附件。")
					}
					return err
				}
				if err = f.attachHandoff(ctx, &in); err != nil {
					return err
				}
				if err = f.attachGroupMessages(ctx, &in); err != nil {
					return err
				}
			}
			frozen, _ := json.Marshal(in)
			tx, e := f.db.BeginTx(ctx, nil)
			if e != nil {
				return e
			}
			if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET data=? WHERE id=? AND done=0", string(frozen), id); e == nil {
				_, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_admission_attempts(id) VALUES(?) ON CONFLICT DO NOTHING", id)
			}
			if e == nil {
				e = tx.Commit()
			}
			_ = tx.Rollback()
			if e != nil {
				return e
			}
		}

		t, err := f.client.Submit(ctx, in.Request)
		if err != nil {
			if errors.Is(err, p.ErrQueueFull) {
				return f.rejectChoices(ctx, id, in, "任务未入队：积压已达到保护上限。请查看并取消不需要的排队任务，或先恢复状态待核对的任务；本条不会自动重试。", noticeAction{Label: "查看任务", Command: "/ps"}, noticeAction{Label: "恢复检查", Command: "/recover"})
			}
			if errors.Is(err, p.ErrForbidden) || errors.Is(err, p.ErrInvalid) || errors.Is(err, p.ErrUnsupported) || errors.Is(err, p.ErrConflict) {
				return f.reject(ctx, id, in, "任务未入队：路由、授权或请求不符合配置。")
			}
			return err
		}
		task = t.ID
		if f.status != nil {
			if err = f.trackTask(ctx, t); err != nil {
				return err
			}
		}
		if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_ingress SET task_id=? WHERE id=?", task, id); err != nil {
			return err
		}
	}
	if f.status != nil {
		return f.discard(ctx, id)
	}
	return f.finishChoices(ctx, id, in, "已排队。", noticeAction{Label: "停止", Command: "/stop " + task}, noticeAction{Label: "查看任务", Command: "/status " + task})
}
func (f *Frontend) ControlOnce(ctx context.Context) error {
	return f.controlOnce(ctx, "control")
}
func (f *Frontend) ordinaryControlsOnce(ctx context.Context) error {
	return f.controlOnce(ctx, "ordinary_control")
}
func (f *Frontend) urgentControlsOnce(ctx context.Context) error {
	return f.controlOnce(ctx, "urgent_control")
}
func (f *Frontend) ModelsOnce(ctx context.Context) error {
	return f.controlOnce(ctx, "model_control")
}
func (f *Frontend) controlOnce(ctx context.Context, kind string) error {
	id, in, _, err := f.pending(ctx, kind)
	if err != nil || id == "" {
		return err
	}
	if !f.authorized(in.Request) {
		return f.discard(ctx, id)
	}
	if in.Notice != "" {
		if err := f.validateNoticeControl(ctx, in); err != nil {
			if errors.Is(err, p.ErrForbidden) || errors.Is(err, sql.ErrNoRows) {
				return f.reject(ctx, id, in, "卡片已失效，请重新查看当前状态。")
			}
			return f.agentError(ctx, id, in, err)
		}
	}
	if target, ok := in.ControlTargets[strings.TrimPrefix(in.Command, "/")]; ok && target.Known && target.ID != "" && target.ID == in.Task {
		task, e := f.client.Get(ctx, target.ID)
		if e != nil {
			return f.agentError(ctx, id, in, e)
		}
		if task.Attempt != target.Attempt || sessionScope(task.Request) != sessionScope(in.Request) {
			return f.reject(ctx, id, in, "原任务已变化，请刷新状态。")
		}
	}
	if bindingCommand(in.Command) {
		if blocked, e := f.ingressBarrier(ctx, id, in, false); e != nil || blocked {
			return e
		}
	}
	if route := f.route(in.Request.Origin); route != nil {
		applyWorkspaceRoute(&in, *route)
	}
	return f.executeControl(ctx, id, in)
}
func (f *Frontend) executeControl(ctx context.Context, id string, in Inbound) error {
	if in.Management && in.Command == "" {
		if f.planner == nil {
			return f.reject(ctx, id, in, "当前入口未启用管理模型，管理消息未执行。可用 /help 查看直接命令；普通消息仍交给当前工程 agent。")
		}
		return f.finish(ctx, id, in, "在 / 后写管理需求，例如：/ 列出可用的执行目标。已有 /agent、/stop 等命令直接执行；普通消息直接交给当前工程 agent。")
	}
	if handled, err := f.agentControl(ctx, id, in); handled {
		return err
	}
	if in.Command == "unsupported" {
		return f.finish(ctx, id, in, "该消息或命令未执行。使用 /help 查看控制入口；图片与文件仅在目标节点声明支持时提交。")
	}
	if in.Task == "" {
		return f.finish(ctx, id, in, "请指定任务 ID；任务入队回执中包含该 ID。")
	}
	task, err := f.client.Get(ctx, in.Task)
	if errors.Is(err, p.ErrNotFound) || errors.Is(err, p.ErrForbidden) {
		return f.finish(ctx, id, in, "该任务不存在或不属于当前会话。")
	}
	if err != nil {
		return err
	}
	if task.Request.Origin != in.Request.Origin || task.Request.Session != in.Request.Session || task.Request.Target != in.Request.Target || task.Request.Workspace != in.Request.Workspace {
		return f.finish(ctx, id, in, "该任务不属于当前会话。")
	}
	if in.Command == "/status" {
		text := "任务：" + task.ID + "\n状态：" + string(task.State)
		if task.Result != nil && task.Result.Model != "" {
			text += "\n实际模型：" + task.Result.Model
		}
		return f.finish(ctx, id, in, text)
	}
	if task.State.Terminal() {
		return f.finish(ctx, id, in, "任务已结束。状态："+string(task.State))
	}
	kind := "cancel"
	var payload json.RawMessage
	if in.Command == "/steer" {
		text := strings.TrimSpace(strings.TrimPrefix(in.Text, "/steer"))
		text = strings.TrimSpace(strings.TrimPrefix(text, task.ID))
		return f.stageSupplement(ctx, id, in, task, text, false)
	}
	_, err = f.client.Control(ctx, task.ID, p.Control{ID: p.Key("feishu-control", id), Kind: kind, Payload: payload})
	if errors.Is(err, p.ErrUnsupported) || errors.Is(err, p.ErrConflict) {
		return f.reject(ctx, id, in, "控制未受理，请查询任务状态。")
	}
	if err != nil {
		return err
	}
	return f.finish(ctx, id, in, "停止请求已提交。")
}
func (f *Frontend) DeliverOnce(ctx context.Context) error {
	_, err := (delivery.Worker{Queue: f.client, Sink: f}).Once(ctx)
	return err
}
func (f *Frontend) Deliver(ctx context.Context, d p.Delivery) error {
	task, err := f.client.Get(ctx, d.TaskID)
	if err != nil {
		return err
	}
	if task.Request.Origin != d.Origin || d.Origin.Frontend != f.config.ID || !f.authorized(task.Request) {
		return p.ErrForbidden
	}
	legacyText := "任务：" + d.TaskID + "\n状态：" + string(d.State)
	text, source := "", sourceSystem
	if d.Result != nil {
		var out struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(d.Result.Output, &out) == nil && out.Text != "" {
			text = out.Text
			legacyText += "\n" + out.Text
			source = messageSource(d.Result.OutputSource)
		}
		if d.Result.Model != "" {
			legacyText += "\n实际模型：" + d.Result.Model
		}
	}
	if text == "" {
		text = "任务已结束，执行节点未返回正文。"
		source = sourceWarning
		if d.State == p.Failed {
			text = "执行失败，执行节点未返回错误详情。"
			source = sourceError
		}
	}
	if source == sourceSystem && d.State == p.Failed {
		source = sourceError
	}
	if source == sourceSystem && (d.State == p.Unknown || d.State == p.Cancelled) {
		source = sourceWarning
	}
	var oldVersion int
	err = f.db.QueryRowContext(ctx, "SELECT render_version FROM hb_feishu_sent WHERE id=?", p.Key("result:"+d.ID, "0")[:32]).Scan(&oldVersion)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && oldVersion <= 8 {
		text = legacyText
	}
	text, err = f.prepareArtifactDelivery(ctx, d, task, text)
	if err != nil {
		return err
	}
	text, source, err = f.resultWithUsage(ctx, d, task, text, source)
	if err != nil {
		return err
	}
	handled, err := f.deliverResultNotice(ctx, d, task, source)
	if err == nil && !handled {
		err = f.sendFrom(ctx, "result:"+d.ID, task.Request.RequestID, d.Origin.Thread != "", text, source)
	}
	if err != nil {
		return err
	}
	request, _ := json.Marshal(task.Request)
	_, err = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_visible_results(task_id,message,request) VALUES(?,?,?) ON CONFLICT DO NOTHING", task.ID, task.Request.RequestID, string(request))
	return err
}

func (f *Frontend) send(ctx context.Context, id, to string, thread bool, text string) error {
	return f.sendFrom(ctx, id, to, thread, text, sourceSystem)
}

func (f *Frontend) sendFrom(ctx context.Context, id, to string, thread bool, text string, source messageSource) error {
	version, err := source.renderVersion()
	if err != nil {
		return err
	}
	lock, _ := f.sendLocks.LoadOrStore(id, &sync.Mutex{})
	mu := lock.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()
	chunks := split(text, 10000)
	for index, chunk := range chunks {
		part := p.Key(id, fmt.Sprint(index))[:32]
		raw := renderMessageCard(chunk, version)
		fingerprint := p.Key(to, fmt.Sprint(thread), raw)
		now := time.Now().UnixMilli()
		if _, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,?) ON CONFLICT DO NOTHING", part, fingerprint, now, version); err != nil {
			return err
		}
		var expected string
		var first int64
		var sent, renderVersion int
		if err := f.db.QueryRowContext(ctx, "SELECT fingerprint,first_attempt,sent,render_version FROM hb_feishu_sent WHERE id=?", part).Scan(&expected, &first, &sent, &renderVersion); err != nil {
			return err
		}
		if renderVersion < 0 || renderVersion > 16 {
			return p.ErrConflict
		}
		if renderVersion != version {
			raw = renderMessageCard(chunk, renderVersion)
			fingerprint = p.Key(to, fmt.Sprint(thread), raw)
		}
		if expected != fingerprint {
			return p.ErrConflict
		}
		if sent != 0 {
			continue
		}
		if now-first > int64((55*time.Minute)/time.Millisecond) {
			return fmt.Errorf("feishu delivery requires manual reconciliation")
		}
		if err := f.reply(ctx, to, part, thread, raw); err != nil {
			var rejected *sendError
			if renderVersion < 2 && errors.As(err, &rejected) && rejected.MissingImageKey {
				fixed := renderCard(chunk, 2)
				if fixed != raw {
					return f.repairRendering(ctx, part, expected, p.Key(to, fmt.Sprint(thread), fixed), renderVersion, now)
				}
			}
			return err
		}
		if _, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_sent SET sent=1 WHERE id=?", part); err != nil {
			return err
		}
	}
	return nil
}

var _ port.DeliverySink = (*Frontend)(nil)
