package feishumanager

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	management "github.com/jiayuwangcj/harness-bridge-public/internal/botmanager"
	"github.com/jiayuwangcj/harness-bridge-public/internal/frontend/feishu"
	"github.com/jiayuwangcj/harness-bridge-public/internal/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Artifacts        *feishu.ArtifactOptions  `json:"artifacts,omitempty"`
	AgentHandoff     bool                     `json:"agent_handoff,omitempty"`
	SessionPicker    bool                     `json:"session_picker,omitempty"`
	CardActions      bool                     `json:"card_actions,omitempty"`
	AuthorizationURL string                   `json:"authorization_url,omitempty"`
	Dialogue         *registry.DialogueConfig `json:"dialogue,omitempty"`
	CAFile           string                   `json:"ca_file,omitempty"`
	TLSCertFile      string                   `json:"tls_cert_file,omitempty"`
	TLSKeyFile       string                   `json:"tls_key_file,omitempty"`
	management.Config
	ID                string `json:"id"`
	Listen            string `json:"listen"`
	TokenFile         string `json:"token_file"`
	Endpoint          string `json:"endpoint"`
	FrontendTokenFile string `json:"frontend_token_file"`
	AllowInsecureHTTP bool   `json:"allow_insecure_http"`
}
type manager struct {
	config   Config
	dialogue registry.DialogueFactories
}
type quiet struct{}

func (quiet) Debug(context.Context, ...interface{}) {}
func (quiet) Info(context.Context, ...interface{})  {}
func (quiet) Warn(context.Context, ...interface{})  {}
func (quiet) Error(context.Context, ...interface{}) {}
func New(raw []byte) (port.Frontend, error) {
	return NewWithDialogue(raw, nil)
}
func NewWithDialogue(raw []byte, factories registry.DialogueFactories) (port.Frontend, error) {
	var c Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.ID == "" || (!c.AllowInsecureHTTP && c.TLSKeyFile == "") || (c.TLSKeyFile == "") != (c.TLSCertFile == "") || c.TokenFile == "" || c.FrontendTokenFile == "" || len(c.Owners) == 0 {
		return nil, p.ErrInvalid
	}
	if c.Artifacts != nil && !c.Artifacts.Native && !c.Artifacts.ExternalLinks {
		return nil, p.ErrInvalid
	}
	if !feishu.ValidAuthorizationURL(c.AuthorizationURL) {
		return nil, p.ErrInvalid
	}
	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		return nil, p.ErrInvalid
	}
	for _, o := range c.Owners {
		if o.Origin.Platform != "feishu" {
			return nil, p.ErrInvalid
		}
	}
	if _, err := client.New(c.Endpoint, "validation-only"); err != nil {
		return nil, err
	}
	if _, err := factories.Build(c.Dialogue); err != nil {
		return nil, err
	}
	return &manager{config: c, dialogue: factories}, nil
}
func (m *manager) ID() string { return m.config.ID }
func (m *manager) Run(ctx context.Context) error {
	parentToken, err := privatefile.Read(m.config.FrontendTokenFile)
	if err != nil {
		return p.ErrInvalid
	}
	parents, err := client.New(m.config.Endpoint, strings.TrimSpace(string(parentToken)), m.config.CAFile)
	if err != nil {
		return err
	}
	token, err := privatefile.Read(m.config.TokenFile)
	if err != nil {
		return p.ErrInvalid
	}
	httpClient := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	connections := &connector{artifacts: m.config.Artifacts, endpoint: m.config.Endpoint, caFile: m.config.CAFile, started: time.Now(), agentHandoff: m.config.AgentHandoff, sessionPicker: m.config.SessionPicker, cardActions: m.config.CardActions, authorizationURL: m.config.AuthorizationURL, dialogue: m.config.Dialogue, factories: m.dialogue}
	s, err := management.Open(m.config.Config, &provisioner{http: httpClient, endpoint: "https://accounts.feishu.cn/oauth/v1/app/registration"}, connections, parents)
	if err != nil {
		return err
	}
	defer s.Close()
	handler, err := management.Handler(s, strings.TrimSpace(string(token)))
	if err != nil {
		return err
	}
	groupHandler, err := groupops.Handler(connections, strings.TrimSpace(string(token)))
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("/v1/conversation/groups", groupHandler)
	mux.Handle("/", handler)
	listener, err := net.Listen("tcp", m.config.Listen)
	if err != nil {
		return p.ErrUnavailable
	}
	defer listener.Close()
	if m.config.TLSKeyFile != "" {
		cert, e := privatefile.Read(m.config.TLSCertFile)
		if e != nil {
			return e
		}
		key, e := privatefile.Read(m.config.TLSKeyFile)
		if e != nil {
			return e
		}
		pair, e := tls.X509KeyPair(cert, key)
		if e != nil {
			return p.ErrInvalid
		}
		listener = tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}})
	}
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workerDone := make(chan error, 1)
	serverDone := make(chan error, 1)
	go func() { workerDone <- s.Run(runCtx) }()
	go func() { serverDone <- server.Serve(listener) }()
	var workerErr error
	workerFinished, serverFinished := false, false
	select {
	case <-ctx.Done():
	case err = <-serverDone:
		serverFinished = true
	case workerErr = <-workerDone:
		workerFinished = true
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 20*time.Second)
	if server.Shutdown(shutdown) != nil {
		_ = server.Close()
	}
	stop()
	if !workerFinished {
		workerErr = <-workerDone
	}
	if !serverFinished {
		err = <-serverDone
	}
	if err != nil && err != http.ErrServerClosed {
		return p.ErrUnavailable
	}
	return workerErr
}

type connector struct {
	groups           sync.Map
	artifacts        *feishu.ArtifactOptions
	agentHandoff     bool
	sessionPicker    bool
	cardActions      bool
	authorizationURL string
	dialogue         *registry.DialogueConfig
	factories        registry.DialogueFactories
	caFile           string
	endpoint         string
	started          time.Time
}

func (c *connector) Identity(ctx context.Context, credentials port.BotCredentials) (string, error) {
	api := lark.NewClient(credentials.App, credentials.Secret, lark.WithLogger(quiet{}), lark.WithReqTimeout(10*time.Second), lark.WithHttpClient(&http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}))
	resp, err := api.Get(ctx, "/open-apis/bot/v3/info", nil, larkcore.AccessTokenTypeTenant)
	if err != nil || resp == nil || resp.StatusCode != 200 {
		return "", p.ErrUnavailable
	}
	var result struct {
		Code int `json:"code"`
		Bot  struct {
			OpenID string `json:"open_id"`
			Active int    `json:"activate_status"`
		} `json:"bot"`
	}
	if json.Unmarshal(resp.RawBody, &result) != nil || result.Code != 0 || result.Bot.OpenID == "" || result.Bot.Active != 2 {
		return "", p.ErrUnavailable
	}
	return result.Bot.OpenID, nil
}

func (c *connector) BotPermissions(ctx context.Context, credentials port.BotCredentials) (port.BotPermissionReport, error) {
	api := lark.NewClient(credentials.App, credentials.Secret, lark.WithLogger(quiet{}), lark.WithReqTimeout(10*time.Second), lark.WithHttpClient(&http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}))
	return readBotPermissions(ctx, api)
}

func readBotPermissions(ctx context.Context, api *lark.Client) (port.BotPermissionReport, error) {
	report := port.BotPermissionReport{Required: []string{"im:message.group_msg"}, Missing: []string{"im:message.group_msg"}}
	resp, err := api.Application.Scope.List(ctx)
	if err != nil || resp == nil || !resp.Success() || resp.Data == nil || resp.Data.Scopes == nil {
		return report, p.ErrUnavailable
	}
	for _, scope := range resp.Data.Scopes {
		if scope != nil && scope.ScopeName != nil && *scope.ScopeName == report.Required[0] && scope.GrantStatus != nil && *scope.GrantStatus == 1 && scope.ScopeType != nil && *scope.ScopeType == "tenant" {
			report.Missing = nil
		}
	}
	return report, nil
}
func (c *connector) Enroll(ctx context.Context, bot port.ManagedBot, commit func(p.Origin) error) error {
	return feishu.EnrollManagedBot(ctx, bot, commit)
}
func (c *connector) Run(ctx context.Context, bot port.ManagedBot) error {
	return c.RunWithConversations(ctx, bot, nil)
}
func (c *connector) RunWithConversations(ctx context.Context, bot port.ManagedBot, register port.ConversationRegistrar) error {
	if bot.Origin == nil {
		return p.ErrInvalid
	}
	config := feishu.Config{CAFile: c.caFile, ID: bot.ID, AppID: bot.Credentials.App, BotOpenID: bot.Identity, SecretFile: bot.SecretFile, StateDir: bot.StateDir, Endpoint: c.endpoint, TokenFile: bot.TokenFile, Routes: []feishu.Route{{Origin: *bot.Origin, Target: bot.Target, Targets: bot.Targets, Workspaces: bot.Workspaces, Binding: bot.Binding, Workspace: bot.Workspace, Session: bot.Session}}}
	config.AgentHandoff = c.agentHandoff
	config.ProjectGroups = bot.ProjectGroups
	config.Artifacts = c.artifacts
	config.SessionPicker = c.sessionPicker
	config.CardActions = c.cardActions
	config.AuthorizationURL = c.authorizationURL
	config.Dialogue = c.dialogue
	raw, _ := json.Marshal(config)
	frontend, err := feishu.NewWithGroupOperations(raw, c.factories, register, func(operations port.ConversationGroups) func() {
		c.groups.Store(bot.ID, operations)
		return func() { c.groups.CompareAndDelete(bot.ID, operations) }
	})
	if err != nil {
		return err
	}
	return frontend.Run(ctx)
}

func (c *connector) GroupOperation(ctx context.Context, o p.GroupOperation) (p.GroupStatus, error) {
	if o.Validate() != nil {
		return p.GroupStatus{}, p.ErrInvalid
	}
	s, ok := c.groups.Load(o.Origin.Frontend)
	if !ok {
		return p.GroupStatus{}, p.ErrForbidden
	}
	return s.(port.ConversationGroups).GroupOperation(ctx, o)
}
func (c *connector) Connection(bot port.ManagedBot) string {
	raw, err := privatefile.Read(filepath.Join(bot.StateDir, "connection.json"))
	if err != nil {
		return "starting"
	}
	var d struct {
		State   string    `json:"state"`
		Updated time.Time `json:"updated"`
	}
	if json.Unmarshal(raw, &d) != nil {
		return "unavailable"
	}
	if d.Updated.Before(c.started) {
		return "starting"
	}
	for _, state := range []string{"connected", "starting", "reconnecting", "disconnected", "connection_error", "stopped"} {
		if state == d.State {
			return state
		}
	}
	return "starting"
}
func (c *connector) URL(bot port.ManagedBot) string {
	if bot.Credentials.App == "" {
		return ""
	}
	return "https://applink.feishu.cn/client/bot/open?" + url.Values{"appId": {bot.Credentials.App}}.Encode()
}
