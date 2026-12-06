package delegation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func Handler(service port.AgentDelegator, token string) (http.Handler, error) {
	if len(token) < 32 || strings.TrimSpace(token) != token || strings.ContainsAny(token, "\r\n") {
		return nil, p.ErrInvalid
	}
	digest := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		provided := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(digest[:], provided[:]) != 1 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":"forbidden"}`)
			return
		}
		var status p.DelegationStatus
		var err error
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/delegations/recover":
			var input p.DelegationRecovery
			decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, p.MaxPayload))
			decoder.DisallowUnknownFields()
			recoverer, ok := service.(port.DelegationRecoverer)
			if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
				err = p.ErrInvalid
			} else if !ok {
				err = p.ErrUnsupported
			} else {
				status, err = recoverer.RecoverDelegation(r.Context(), input)
			}
		case r.Method == http.MethodPost && r.URL.Path == "/v1/delegations":
			var input p.DelegationRequest
			decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, p.MaxPayload))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF {
				err = p.ErrInvalid
			} else {
				status, err = service.SubmitDelegation(r.Context(), input)
			}
		case strings.HasPrefix(r.URL.Path, "/v1/delegations/"):
			id := strings.TrimPrefix(r.URL.Path, "/v1/delegations/")
			if r.Method == http.MethodGet && p.ValidDelegationID(id) {
				status, err = service.DelegationStatus(r.Context(), id)
			} else if r.Method == http.MethodPost && strings.HasSuffix(id, "/cancel") && p.ValidDelegationID(strings.TrimSuffix(id, "/cancel")) {
				status, err = service.CancelDelegation(r.Context(), strings.TrimSuffix(id, "/cancel"))
			} else {
				err = p.ErrInvalid
			}
		default:
			err = p.ErrNotFound
		}
		if err != nil {
			code := http.StatusServiceUnavailable
			message := "unavailable"
			for _, mapped := range []struct {
				err     error
				code    int
				message string
			}{{p.ErrInvalid, 400, "invalid_request"}, {p.ErrForbidden, 403, "forbidden"}, {p.ErrNotFound, 404, "not_found"}, {p.ErrConflict, 409, "conflict"}} {
				if errors.Is(err, mapped.err) {
					code = mapped.code
					message = mapped.message
					break
				}
			}
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
			return
		}
		_ = json.NewEncoder(w).Encode(status)
	}), nil
}

type Client struct {
	base, token string
	http        *http.Client
}

func NewClient(base, token string, allowHTTP bool) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "https" && !(allowHTTP && u.Scheme == "http") || len(token) < 32 || strings.ContainsAny(token, "\r\n") {
		return nil, p.ErrInvalid
	}
	return &Client{base: strings.TrimRight(base, "/"), token: token, http: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) call(ctx context.Context, method, path string, input any) (p.DelegationStatus, error) {
	var status p.DelegationStatus
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			return status, p.ErrInvalid
		}
		body = bytes.NewReader(raw)
	}
	r, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return status, p.ErrInvalid
	}
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(r)
	if err != nil {
		return status, p.ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		switch resp.StatusCode {
		case 400:
			return status, p.ErrInvalid
		case 403:
			return status, p.ErrForbidden
		case 404:
			return status, p.ErrNotFound
		case 409:
			return status, p.ErrConflict
		}
		return status, p.ErrUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, p.MaxPayload+1))
	if err != nil || len(raw) > p.MaxPayload || json.Unmarshal(raw, &status) != nil {
		return status, p.ErrUnavailable
	}
	return status, nil
}
func (c *Client) SubmitDelegation(ctx context.Context, r p.DelegationRequest) (p.DelegationStatus, error) {
	return c.call(ctx, "POST", "/v1/delegations", r)
}
func (c *Client) DelegationStatus(ctx context.Context, id string) (p.DelegationStatus, error) {
	if !p.ValidDelegationID(id) {
		return p.DelegationStatus{}, p.ErrInvalid
	}
	return c.call(ctx, "GET", "/v1/delegations/"+id, nil)
}
func (c *Client) CancelDelegation(ctx context.Context, id string) (p.DelegationStatus, error) {
	if !p.ValidDelegationID(id) {
		return p.DelegationStatus{}, p.ErrInvalid
	}
	return c.call(ctx, "POST", "/v1/delegations/"+id+"/cancel", nil)
}
func (c *Client) RecoverDelegation(ctx context.Context, r p.DelegationRecovery) (p.DelegationStatus, error) {
	return c.call(ctx, "POST", "/v1/delegations/recover", r)
}

var _ port.AgentDelegator = (*Client)(nil)
