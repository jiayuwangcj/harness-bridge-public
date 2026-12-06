package feishu

// The setup receiver is deliberately separate from Frontend: it has no task
// client, model, delivery transport, or authority to change the allowlist.
import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"github.com/larksuite/oapi-sdk-go/v3/ws"
)

type SetupConfig struct {
	Credentials string
	StateDir    string
	Frontend    string
}
type SetupState struct {
	Version    string     `json:"version"`
	Connection string     `json:"connection"`
	Updated    time.Time  `json:"updated"`
	ErrorCode  int        `json:"error_code,omitempty"`
	Candidates []p.Origin `json:"candidates"`
}
type SetupCapture struct {
	mu                  sync.Mutex
	app, frontend, path string
	state               SetupState
}

func NewSetupCapture(app, frontend, stateDir string) (*SetupCapture, error) {
	if strings.TrimSpace(app) == "" || strings.TrimSpace(frontend) == "" || !filepath.IsAbs(stateDir) {
		return nil, p.ErrInvalid
	}
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, p.ErrUnavailable
	}
	info, err := os.Lstat(stateDir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrInvalid
	}
	capture := &SetupCapture{app: app, frontend: frontend, path: filepath.Join(stateDir, "status.json"), state: SetupState{Version: "hb.feishu.setup.v1", Connection: "starting", Candidates: []p.Origin{}}}
	if _, err := os.Lstat(capture.path); err == nil {
		raw, err := privatefile.Read(capture.path)
		if err != nil {
			return nil, err
		}
		var old SetupState
		if json.Unmarshal(raw, &old) != nil || old.Version != capture.state.Version {
			return nil, p.ErrInvalid
		}
		if len(old.Candidates) > 64 {
			return nil, p.ErrInvalid
		}
		for _, origin := range old.Candidates {
			if origin.Validate() != nil || origin.Platform != "feishu" || origin.App != app || origin.Frontend != frontend {
				return nil, p.ErrInvalid
			}
		}
		capture.state.Candidates = old.Candidates
	} else if !os.IsNotExist(err) {
		return nil, p.ErrUnavailable
	}
	if err := capture.SetConnection("starting", 0); err != nil {
		return nil, err
	}
	return capture, nil
}
func (c *SetupCapture) save() error {
	c.state.Updated = time.Now().UTC()
	file, err := os.CreateTemp(filepath.Dir(c.path), ".setup-*")
	if err != nil {
		return p.ErrUnavailable
	}
	defer os.Remove(file.Name())
	if err = json.NewEncoder(file).Encode(c.state); err != nil {
		file.Close()
		return p.ErrUnavailable
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return p.ErrUnavailable
	}
	if err = file.Close(); err != nil {
		return p.ErrUnavailable
	}
	if err = os.Rename(file.Name(), c.path); err != nil {
		return p.ErrUnavailable
	}
	return nil
}
func (c *SetupCapture) SetConnection(state string, code int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.Connection = state
	c.state.ErrorCode = code
	return c.save()
}
func (c *SetupCapture) Accept(_ context.Context, e *im.P2MessageReceiveV1) error {
	if e == nil || e.EventV2Base == nil || e.EventV2Base.Header == nil || e.EventV2Base.Header.AppID != c.app || e.Event == nil || e.Event.Message == nil || e.Event.Sender == nil {
		return nil
	}
	header, sender, message := e.EventV2Base.Header, e.Event.Sender, e.Event.Message
	if value(sender.SenderType) != "user" || sender.SenderId == nil || (value(sender.TenantKey) != "" && value(sender.TenantKey) != header.TenantKey) {
		return nil
	}
	kind := value(message.ChatType)
	if kind != "p2p" && kind != "group" {
		return nil
	}
	thread := messageThread(message)
	origin := p.Origin{Frontend: c.frontend, Platform: "feishu", App: c.app, Tenant: header.TenantKey, Kind: kind, Chat: value(message.ChatId), Thread: thread, Actor: value(sender.SenderId.OpenId)}
	if origin.Validate() != nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, candidate := range c.state.Candidates {
		if candidate == origin {
			return nil
		}
	}
	if len(c.state.Candidates) >= 64 {
		return nil
	}
	c.state.Candidates = append(c.state.Candidates, origin)
	if err := c.save(); err != nil {
		c.state.Candidates = c.state.Candidates[:len(c.state.Candidates)-1]
		return err
	}
	return nil
}
func RunSetup(ctx context.Context, config SetupConfig) error {
	raw, err := privatefile.Read(config.Credentials)
	if err != nil {
		return err
	}
	var credentials struct {
		AppID  string `json:"app_id"`
		Secret string `json:"app_secret"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&credentials) != nil || decoder.Decode(new(any)) != io.EOF || strings.TrimSpace(credentials.Secret) == "" {
		return p.ErrInvalid
	}
	capture, err := NewSetupCapture(credentials.AppID, config.Frontend, config.StateDir)
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	failures := make(chan error, 1)
	update := func(state string, code int) {
		if err := capture.SetConnection(state, code); err != nil {
			select {
			case failures <- err:
			default:
			}
			cancel()
		}
	}
	eventHandler := dispatcher.NewEventDispatcher("", "").OnP2MessageReceiveV1(capture.Accept)
	eventHandler.Config.Logger = quietLogger{}
	socket := ws.NewClient(credentials.AppID, credentials.Secret,
		ws.WithLogger(quietLogger{}), ws.WithEventHandler(eventHandler),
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
	err = socket.Start(runCtx)
	select {
	case failure := <-failures:
		return failure
	default:
	}
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return p.ErrUnavailable
	}
	return nil
}
