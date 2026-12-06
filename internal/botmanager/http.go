package botmanager

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/tlsclient"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func Handler(s *Service, token string) (http.Handler, error) {
	if len(token) < 32 || strings.TrimSpace(token) != token || strings.ContainsAny(token, "\r\n") {
		return nil, p.ErrInvalid
	}
	expected := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(expected[:], got[:]) != 1 {
			w.WriteHeader(403)
			io.WriteString(w, `{"error":"forbidden"}`)
			return
		}
		if r.Method == "GET" && r.URL.Path == "/healthz" {
			io.WriteString(w, `{"ok":true}`)
			return
		}
		if r.Method != "POST" || r.URL.Path != "/v1/bots/operations" {
			w.WriteHeader(404)
			io.WriteString(w, `{"error":"not_found"}`)
			return
		}
		var op p.BotOperation
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384))
		d.DisallowUnknownFields()
		if d.Decode(&op) != nil || d.Decode(new(any)) != io.EOF {
			w.WriteHeader(400)
			io.WriteString(w, `{"error":"invalid_request"}`)
			return
		}
		views, err := s.Operation(r.Context(), op)
		if err != nil {
			code := 503
			message := "unavailable"
			for _, e := range []struct {
				err  error
				code int
				name string
			}{{p.ErrInvalid, 400, "invalid_request"}, {p.ErrForbidden, 403, "forbidden"}, {p.ErrConflict, 409, "conflict"}, {p.ErrNotFound, 404, "not_found"}} {
				if errors.Is(err, e.err) {
					code = e.code
					message = e.name
					break
				}
			}
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"version": p.BotManagementVersion, "bots": views})
	}), nil
}

type Client struct {
	base, token string
	http        *http.Client
}

func NewClient(base, token string, allowHTTP bool, caFiles ...string) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "https" && !(allowHTTP && u.Scheme == "http") || len(token) < 32 || strings.ContainsAny(token, "\r\n") {
		return nil, p.ErrInvalid
	}
	ca := ""
	if len(caFiles) > 0 {
		ca = caFiles[0]
	}
	httpClient, e := tlsclient.New(ca, 15*time.Second)
	if e != nil {
		return nil, e
	}
	return &Client{base: strings.TrimRight(base, "/"), token: token, http: httpClient}, nil
}
func (c *Client) Operation(ctx context.Context, op p.BotOperation) (json.RawMessage, error) {
	raw, _ := json.Marshal(op)
	r, err := http.NewRequestWithContext(ctx, "POST", c.base+"/v1/bots/operations", bytes.NewReader(raw))
	if err != nil {
		return nil, p.ErrInvalid
	}
	// A mutation is sent once; no redirects or automatic replay after a lost
	// response. The owner can query the durable alias in a later tool call.
	r.GetBody = nil
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(r)
	if err != nil {
		return nil, p.ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		for _, e := range []struct {
			code int
			err  error
		}{{400, p.ErrInvalid}, {403, p.ErrForbidden}, {404, p.ErrNotFound}, {409, p.ErrConflict}} {
			if resp.StatusCode == e.code {
				return nil, e.err
			}
		}
		return nil, p.ErrUnavailable
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 128*1024+1))
	if err != nil || len(body) > 128*1024 || !json.Valid(body) {
		return nil, p.ErrUnavailable
	}
	return body, nil
}
