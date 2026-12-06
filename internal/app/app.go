package app

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/internal/dialogue/anthropic"
	"github.com/jiayuwangcj/harness-bridge-public/internal/frontend/feishu"
	"github.com/jiayuwangcj/harness-bridge-public/internal/frontend/feishumanager"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/antigravity"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/claudecode"
	codexprovider "github.com/jiayuwangcj/harness-bridge-public/internal/provider/codex"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/dsh"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/echo"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	authtool "github.com/jiayuwangcj/harness-bridge-public/internal/tool/authorization"
	bottool "github.com/jiayuwangcj/harness-bridge-public/internal/tool/botmanager"
	clustertool "github.com/jiayuwangcj/harness-bridge-public/internal/tool/cluster"
	cardtool "github.com/jiayuwangcj/harness-bridge-public/internal/tool/conversation"
	"github.com/jiayuwangcj/harness-bridge-public/internal/tool/delegate"
	grouptool "github.com/jiayuwangcj/harness-bridge-public/internal/tool/groupops"
	"github.com/jiayuwangcj/harness-bridge-public/internal/tool/larkcli"
	mcptool "github.com/jiayuwangcj/harness-bridge-public/internal/tool/mcp"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/direct"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/httpapi"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/nodelink"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/tlsclient"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/client"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

type ProviderConfig struct {
	Kind    string          `json:"kind"`
	Options json.RawMessage `json:"options"`
}
type NodeConfig struct {
	Watchdog   node.WatchdogOptions  `json:"watchdog,omitempty"`
	ID         string                `json:"id"`
	Slots      int64                 `json:"slots"`
	Workspaces []node.LocalWorkspace `json:"workspaces"`
	Pools      []p.Pool              `json:"pools,omitempty"`
	Providers  []ProviderConfig      `json:"providers"`
}
type HubConfig struct {
	CAFile    string `json:"ca_file,omitempty"`
	URL       string `json:"url"`
	TokenFile string `json:"token_file"`
}
type TLSConfig struct {
	Certificate string `json:"certificate"`
	Key         string `json:"key"`
}
type Config struct {
	QueueLimits        sqlstore.QueueLimits    `json:"queue_limits,omitempty"`
	ArtifactGateway    *artifact.GatewayConfig `json:"artifact_gateway,omitempty"`
	ClusterReadOrigins []p.Origin              `json:"cluster_read_origins,omitempty"`
	Version            string                  `json:"version"`
	Mode               string                  `json:"mode"`
	Listen             string                  `json:"listen"`
	StateDir           string                  `json:"state_dir"`
	DatabaseDSNFile    string                  `json:"database_dsn_file,omitempty"`
	Credentials        coordinator.Tokens      `json:"credentials,omitempty"`
	Grants             coordinator.ACL         `json:"grants,omitempty"`
	AccessFile         string                  `json:"access_file,omitempty"`
	Node               NodeConfig              `json:"node,omitempty"`
	Hub                HubConfig               `json:"hub,omitempty"`
	TLS                TLSConfig               `json:"tls,omitempty"`
	Frontends          []ProviderConfig        `json:"frontends,omitempty"`
}

func ReadSecret(path string) ([]byte, error) {
	return privatefile.Read(path)
}
func Load(path string) (Config, error) {
	var c Config
	raw, err := ReadSecret(path)
	if err != nil {
		return c, err
	}
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.DisallowUnknownFields()
	if err = d.Decode(&c); err != nil {
		return c, p.ErrInvalid
	}
	if err = d.Decode(new(any)); err != io.EOF {
		return c, p.ErrInvalid
	}
	if c.Node.Watchdog.Validate() != nil {
		return c, p.ErrInvalid
	}
	if c.QueueLimits.Validate() != nil {
		return c, p.ErrInvalid
	}
	if c.Version != "hb.config.v1" {
		return c, p.ErrInvalid
	}
	if c.AccessFile != "" && !filepath.IsAbs(c.AccessFile) {
		return c, p.ErrInvalid
	}
	if c.Mode == "" {
		c.Mode = "direct"
	}
	if c.ArtifactGateway != nil && (c.Mode != "hub" && c.Mode != "direct" || !p.ValidArtifactBaseURL(c.ArtifactGateway.PublicBaseURL) || !filepath.IsAbs(c.ArtifactGateway.SigningKeyFile) || c.ArtifactGateway.TTLSeconds != 0 && (c.ArtifactGateway.TTLSeconds < 60 || c.ArtifactGateway.TTLSeconds > 7*86400)) {
		return c, p.ErrInvalid
	}
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8080"
	}
	seenOrigins := map[p.Origin]bool{}
	for _, origin := range c.ClusterReadOrigins {
		if origin.Validate() != nil || seenOrigins[origin] {
			return c, p.ErrInvalid
		}
		seenOrigins[origin] = true
	}
	return c, nil
}

type Application struct {
	Providers *registry.Factories
	Frontends map[string]port.FrontendFactory
	Modes     map[string]func(context.Context, Config) error
}

func New() *Application {
	a := &Application{Providers: registry.NewFactories()}
	_ = a.Providers.Register("echo", echo.New)
	toolFactories := registry.ToolFactories{"feishu-cli": larkcli.New, "mcp": mcptool.New, "delegate": delegate.New, "bot-manager": bottool.New, "conversation-cards": cardtool.New, "conversation-groups": grouptool.New, "cluster": clustertool.New, "authorization": authtool.New}
	_ = a.Providers.Register("dsh", func(raw []byte) (port.Provider, error) { return dsh.NewWithTools(raw, toolFactories) })
	_ = a.Providers.Register("codex", func(raw []byte) (port.Provider, error) { return codexprovider.NewWithTools(raw, toolFactories) })
	_ = a.Providers.Register("claude-code", func(raw []byte) (port.Provider, error) { return claudecode.NewWithTools(raw, toolFactories) })
	_ = a.Providers.Register("antigravity", antigravity.New)
	planners := registry.DialogueFactories{"anthropic-tools": anthropic.New}
	a.Frontends = map[string]port.FrontendFactory{
		"feishu":           func(raw []byte) (port.Frontend, error) { return feishu.NewWithDialogue(raw, planners) },
		"feishu-botfather": func(raw []byte) (port.Frontend, error) { return feishumanager.NewWithDialogue(raw, planners) },
	}
	a.Modes = map[string]func(context.Context, Config) error{"direct": a.runDirect, "hub": a.runHub, "node": a.runNode, "frontend": a.runFrontends}
	return a
}
func (a *Application) runFrontends(ctx context.Context, c Config) error {
	if len(c.Frontends) == 0 {
		return p.ErrInvalid
	}
	frontends := make([]port.Frontend, 0, len(c.Frontends))
	seen := map[string]bool{}
	for _, module := range c.Frontends {
		factory, ok := a.Frontends[module.Kind]
		if !ok {
			return p.ErrUnsupported
		}
		frontend, err := factory(module.Options)
		if err != nil {
			return err
		}
		if frontend.ID() == "" || seen[frontend.ID()] {
			return p.ErrInvalid
		}
		seen[frontend.ID()] = true
		frontends = append(frontends, frontend)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, len(frontends))
	for _, frontend := range frontends {
		go func() { done <- frontend.Run(runCtx); cancel() }()
	}
	var first error
	for range frontends {
		if err := <-done; err != nil && first == nil {
			first = err
		}
	}
	return first
}
func (a *Application) Run(ctx context.Context, c Config) error {
	runner, ok := a.Modes[c.Mode]
	if !ok {
		return p.ErrUnsupported
	}
	return runner(ctx, c)
}
func state(c Config) error {
	if !filepath.IsAbs(c.StateDir) {
		return p.ErrInvalid
	}
	if err := os.MkdirAll(c.StateDir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(c.StateDir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("state directory requires mode 0700")
	}
	return nil
}
func (a *Application) executor(ctx context.Context, c Config, peers port.TaskClient) (*node.Executor, func(), error) {
	if err := state(c); err != nil {
		return nil, nil, err
	}
	r := registry.New()
	for _, config := range c.Node.Providers {
		provider, err := a.Providers.Build(config.Kind, config.Options)
		if err != nil {
			return nil, nil, err
		}
		if err := r.Register(provider); err != nil {
			return nil, nil, err
		}
	}
	db, err := drivers.SQLite(ctx, filepath.Join(c.StateDir, "node.sqlite"))
	if err != nil {
		return nil, nil, err
	}
	journal, err := node.NewJournal(ctx, db)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	executor, err := node.NewExecutor(ctx, c.Node.ID, c.Node.Slots, r, journal, c.Node.Workspaces, c.Node.Pools, peers)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	executor.Watchdog = c.Node.Watchdog
	if err = executor.EnableArtifacts(ctx, filepath.Join(c.StateDir, "artifacts")); err != nil {
		db.Close()
		return nil, nil, err
	}
	return executor, func() {
		wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = executor.Wait(wait)
		executor.CloseProviders()
		db.Close()
	}, nil
}
func (a *Application) runNode(ctx context.Context, c Config) error {
	raw, err := ReadSecret(c.Hub.TokenFile)
	if err != nil {
		return err
	}
	token := strings.TrimSpace(string(raw))
	if len(token) < 32 {
		return p.ErrInvalid
	}
	peer, err := client.New(c.Hub.URL, token, c.Hub.CAFile)
	if err != nil {
		return err
	}
	u, err := url.Parse(c.Hub.URL)
	if err != nil {
		return p.ErrInvalid
	}
	schemes := map[string]string{"http": "ws", "https": "wss"}
	u.Scheme = schemes[u.Scheme]
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/nodes/connect"
	executor, close, err := a.executor(ctx, c, peer)
	if err != nil {
		return err
	}
	defer close()
	httpClient, err := tlsclient.New(c.Hub.CAFile, 0)
	if err != nil {
		return err
	}
	return (&nodelink.Connector{URL: u.String(), Token: token, Executor: executor, HTTPClient: httpClient}).Run(ctx)
}
func (a *Application) runHub(ctx context.Context, c Config) error {
	if err := c.Credentials.Validate(); err != nil {
		return err
	}
	raw, err := ReadSecret(c.DatabaseDSNFile)
	if err != nil {
		return err
	}
	db, err := drivers.PostgreSQL(ctx, strings.TrimSpace(string(raw)))
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := sqlstore.New(ctx, db, c.QueueLimits)
	if err != nil {
		return err
	}
	auth, policy := access(c)
	service := &coordinator.Service{Store: store, Policy: policy, ClusterEnabled: true, ClusterReadOrigins: c.ClusterReadOrigins}
	link := &nodelink.Hub{Store: store, Auth: auth}
	artifacts, closeArtifacts, err := artifactGateway(ctx, c)
	if err != nil {
		return err
	}
	defer closeArtifacts()
	mux := (&httpapi.API{Service: service, Auth: auth, Manager: link, Artifacts: artifacts}).Handler()
	mux.Handle("GET /v1/nodes/connect", link)
	return serve(ctx, c, mux)
}
func (a *Application) runDirect(ctx context.Context, c Config) error {
	if err := c.Credentials.Validate(); err != nil {
		return err
	}
	for _, credential := range c.Credentials {
		if credential.Role != "frontend" {
			return p.ErrInvalid
		}
	}
	if err := state(c); err != nil {
		return err
	}
	db, err := drivers.SQLite(ctx, filepath.Join(c.StateDir, "control.sqlite"))
	if err != nil {
		return err
	}
	defer db.Close()
	store, err := sqlstore.New(ctx, db, c.QueueLimits)
	if err != nil {
		return err
	}
	executor, close, err := a.executor(ctx, c, nil)
	if err != nil {
		return err
	}
	defer close()
	auth, policy := access(c)
	service := &coordinator.Service{Store: store, Policy: policy}
	artifacts, closeArtifacts, err := artifactGateway(ctx, c)
	if err != nil {
		return err
	}
	defer closeArtifacts()
	mux := (&httpapi.API{Service: service, Auth: auth, Manager: executor, Artifacts: artifacts}).Handler()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { err := (direct.Runner{Store: store, Executor: executor}).Run(runCtx); done <- err; cancel() }()
	err = serve(runCtx, c, mux)
	cancel()
	workerErr := <-done
	if err != nil {
		return err
	}
	return workerErr
}
func access(c Config) (port.Authenticator, port.Policy) {
	if c.AccessFile == "" {
		return c.Credentials, c.Grants
	}
	a := coordinator.FileAccess{Path: c.AccessFile, Credentials: c.Credentials, Grants: c.Grants}
	return a, a
}
func serve(ctx context.Context, c Config, handler http.Handler) error {
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	if c.TLS.Certificate != "" || c.TLS.Key != "" {
		pair, err := tls.LoadX509KeyPair(c.TLS.Certificate, c.TLS.Key)
		if err != nil {
			return p.ErrInvalid
		}
		listener = tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}})
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdown)
		case <-done:
		}
	}()
	err = server.Serve(listener)
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
