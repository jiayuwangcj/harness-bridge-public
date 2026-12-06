package authorization

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/tlsclient"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Client struct {
	http     *http.Client
	endpoint string
	token    string
}

var errorsByStatus = map[int]error{
	http.StatusBadRequest: p.ErrInvalid, http.StatusForbidden: p.ErrForbidden,
	http.StatusNotFound: p.ErrNotFound, http.StatusConflict: p.ErrConflict,
	http.StatusUnprocessableEntity: p.ErrUnsupported,
}

func decode(data []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(value) != nil || d.Decode(new(any)) != io.EOF {
		return p.ErrInvalid
	}
	return nil
}

func NewClient(socket string) (*Client, error) {
	if !absolute(socket) {
		return nil, p.ErrInvalid
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	return &Client{endpoint: "http://localhost/authorization", http: &http.Client{Transport: transport, Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}}, nil
}

func NewRemoteClient(endpoint, caFile, tokenFile string) (*Client, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || u.Path != "" && u.Path != "/" && !p.ValidPeerID(strings.Trim(u.Path, "/")) {
		return nil, p.ErrInvalid
	}
	token, err := readToken(tokenFile)
	if err != nil {
		return nil, err
	}
	httpClient, err := tlsclient.New(caFile, 12*time.Second)
	if err != nil {
		return nil, err
	}
	return &Client{http: httpClient, endpoint: strings.TrimRight(endpoint, "/") + "/authorization", token: token}, nil
}

func (c *Client) Request(ctx context.Context, request Request) (Receipt, error) {
	payload, err := json.Marshal(request)
	if err != nil {
		return Receipt{}, p.ErrInvalid
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(payload))
	if err != nil {
		return Receipt{}, p.ErrInvalid
	}
	req.GetBody = nil
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Receipt{}, p.ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if err := errorsByStatus[resp.StatusCode]; err != nil {
			return Receipt{}, err
		}
		return Receipt{}, p.ErrUnavailable
	}
	var out Receipt
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8193))
	if err != nil || len(raw) > 8192 || decode(raw, &out) != nil || reqActionInvalid(request.Action, out) {
		return Receipt{}, p.ErrUnavailable
	}
	return out, nil
}

func reqActionInvalid(action string, out Receipt) bool {
	if action == "list" {
		return out.State != "available" || len(out.Operations) == 0
	}
	return !p.ValidDelegationID(out.ID)
}

func (c *Client) Wait(ctx context.Context, req Request) (Receipt, error) {
	req.Action = "status"
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		out, err := c.Request(ctx, req)
		if err != nil || out.State != "waiting" && out.State != "running" {
			return out, err
		}
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-tick.C:
		}
	}
}

func (s *Service) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost || r.URL.Path != "/authorization" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if allowed, _ := r.Context().Value(peerKey{}).(bool); !allowed {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var req Request
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
		if err != nil || decode(body, &req) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		out, err := s.Request(ctx, req)
		if err != nil {
			for status, known := range errorsByStatus {
				if errors.Is(err, known) {
					w.WriteHeader(status)
					return
				}
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
}

type peerKey struct{}
