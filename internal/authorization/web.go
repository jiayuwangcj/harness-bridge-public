package authorization

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"html/template"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type WebConfig struct {
	Listen            string `json:"listen"`
	Certificate       string `json:"certificate"`
	Key               string `json:"key"`
	AgentTokenFile    string `json:"agent_token_file"`
	Operator          string `json:"operator"`
	OperatorTokenFile string `json:"operator_token_file"`
}

type webAccess struct {
	config   WebConfig
	tls      tls.Certificate
	agent    string
	operator string
}

func readToken(path string) (string, error) {
	if trustedPath(path, false) != nil {
		return "", p.ErrInvalid
	}
	raw, err := privatefile.Read(path)
	defer clear(raw)
	token := strings.TrimSpace(string(raw))
	if err != nil || len(token) < 32 || strings.ContainsAny(token, "\x00\r\n") {
		return "", p.ErrInvalid
	}
	return token, nil
}

func loadWeb(config WebConfig) (*webAccess, error) {
	if _, _, err := net.SplitHostPort(config.Listen); err != nil || !p.ValidPeerID(config.Operator) ||
		trustedPath(config.Certificate, false) != nil || trustedPath(config.Key, false) != nil {
		return nil, p.ErrInvalid
	}
	pair, err := tls.LoadX509KeyPair(config.Certificate, config.Key)
	if err != nil {
		return nil, p.ErrInvalid
	}
	agent, err := readToken(config.AgentTokenFile)
	if err != nil {
		return nil, err
	}
	operator, err := readToken(config.OperatorTokenFile)
	if err != nil || sameToken(agent, operator) {
		return nil, p.ErrInvalid
	}
	return &webAccess{config: config, tls: pair, agent: agent, operator: operator}, nil
}

func sameToken(left, right string) bool {
	a, b := sha256.Sum256([]byte(left)), sha256.Sum256([]byte(right))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

func (s *Service) serveWeb(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.web.config.Listen)
	if err != nil {
		return p.ErrUnavailable
	}
	defer listener.Close()
	server := &http.Server{Handler: s.webHandler(), ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 8 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8192}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	if err := server.Serve(tls.NewListener(listener, &tls.Config{
		Certificates: []tls.Certificate{s.web.tls}, MinVersion: tls.VersionTLS12,
	})); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return p.ErrUnavailable
	}
	return nil
}

var passwordPage = template.Must(template.New("authorization").Parse(`<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>HB 远程授权</title></head><body><main><h1>HB 远程授权</h1>
<dl><dt>操作</dt><dd>{{.Operation}}</dd><dt>远端</dt><dd>{{.Target}}</dd>
<dt>凭据用途</dt><dd>{{.Purpose}}</dd><dt>状态</dt><dd>{{.State}}</dd></dl>
{{if .Ready}}<form method="post" autocomplete="off"><input type="hidden" name="csrf" value="{{.CSRF}}">
<label>密码 <input type="password" name="password" maxlength="1024" required autocomplete="off"></label>
<button type="submit">确认并发送一次</button></form>
{{else}}<a href="">刷新状态</a>{{end}}</main></body></html>`))

func (w *webAccess) csrf(id string) string {
	mac := hmac.New(sha256.New, []byte(w.operator))
	_, _ = mac.Write([]byte("hb-authorization:" + id))
	return hex.EncodeToString(mac.Sum(nil))
}

func (s *Service) webHandler() http.Handler {
	taskAPI := s.handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if r.URL.Path == "/healthz" && r.Method == http.MethodGet {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Path == "/authorization" || r.URL.Path == "/worker" {
			token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !sameToken(token, s.web.agent) {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if r.URL.Path == "/worker" {
				s.workerHandler(w, r)
				return
			}
			taskAPI.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), peerKey{}, true)))
			return
		}

		id, prefixed := strings.CutPrefix(r.URL.Path, "/approve/")
		if !prefixed || !p.ValidDelegationID(id) || r.URL.RawQuery != "" ||
			r.Method != http.MethodGet && r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		user, token, ok := r.BasicAuth()
		if !ok || !sameToken(user, s.web.config.Operator) || !sameToken(token, s.web.operator) {
			w.Header().Set("WWW-Authenticate", `Basic realm="HB Authorization", charset="UTF-8"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		receipt, action, _, err := s.Inspect(ctx, id)
		if err != nil || !receipt.Remote {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		csrf := s.web.csrf(id)
		if r.Method == http.MethodPost {
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			if r.ParseForm() != nil || len(r.PostForm["csrf"]) != 1 || len(r.PostForm["password"]) != 1 ||
				!sameToken(r.PostForm.Get("csrf"), csrf) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			password := []byte(r.PostForm.Get("password"))
			delete(r.PostForm, "password")
			delete(r.Form, "password")
			if err := s.submitRemote(ctx, id, password); err != nil {
				w.WriteHeader(http.StatusConflict)
				return
			}
			w.Header().Set("Location", id)
			w.WriteHeader(http.StatusSeeOther)
			return
		}
		purpose := "sudo 认证"
		if action.Kind == "bitwarden" {
			purpose = "目标端 Bitwarden 主密码"
		}
		state := receipt.State
		if receipt.Reason != "" {
			state += " · " + receipt.Reason
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = passwordPage.Execute(w, struct {
			Operation, Target, Purpose, State, CSRF string
			Ready                                   bool
		}{
			Operation: receipt.Operation, Target: action.Description(), Purpose: purpose, State: state, CSRF: csrf,
			Ready: receipt.State == "waiting" && s.remoteReady(id),
		})
	})
}
