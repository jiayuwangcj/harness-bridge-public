package groupops

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/tlsclient"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func Handler(s port.ConversationGroups, token string) (http.Handler, error) {
	if s == nil || len(token) < 32 || strings.TrimSpace(token) != token || strings.ContainsAny(token, "\r\n") {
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
		if r.Method != "POST" || r.URL.Path != "/v1/conversation/groups" {
			w.WriteHeader(404)
			io.WriteString(w, `{"error":"not_found"}`)
			return
		}
		var op p.GroupOperation
		var status p.GroupStatus
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		d.DisallowUnknownFields()
		var e error
		if d.Decode(&op) != nil || d.Decode(new(any)) != io.EOF {
			e = p.ErrInvalid
		} else {
			status, e = s.GroupOperation(r.Context(), op)
		}
		if e != nil {
			code := 503
			name := "unavailable"
			for _, m := range []struct {
				err  error
				code int
				name string
			}{{p.ErrInvalid, 400, "invalid_request"}, {p.ErrForbidden, 403, "forbidden"}, {p.ErrConflict, 409, "conflict"}, {p.ErrNotFound, 404, "not_found"}} {
				if errors.Is(e, m.err) {
					code = m.code
					name = m.name
					break
				}
			}
			w.WriteHeader(code)
			json.NewEncoder(w).Encode(map[string]string{"error": name})
			return
		}
		json.NewEncoder(w).Encode(status)
	}), nil
}

type Client struct {
	base, token string
	http        *http.Client
}

func NewClient(base, token string, allowHTTP bool, caFiles ...string) (*Client, error) {
	u, e := url.Parse(base)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || u.Scheme != "https" && !(allowHTTP && u.Scheme == "http") || len(token) < 32 || strings.ContainsAny(token, "\r\n") {
		return nil, p.ErrInvalid
	}
	ca := ""
	if len(caFiles) > 0 {
		ca = caFiles[0]
	}
	httpClient, e := tlsclient.New(ca, 25*time.Second)
	if e != nil {
		return nil, e
	}
	return &Client{base: strings.TrimRight(base, "/"), token: token, http: httpClient}, nil
}
func (c *Client) Operation(ctx context.Context, op p.GroupOperation) (p.GroupStatus, error) {
	var s p.GroupStatus
	if op.Validate() != nil {
		return s, p.ErrInvalid
	}
	raw, _ := json.Marshal(op)
	r, e := http.NewRequestWithContext(ctx, "POST", c.base+"/v1/conversation/groups", bytes.NewReader(raw))
	if e != nil {
		return s, p.ErrInvalid
	}
	r.GetBody = nil
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	resp, e := c.http.Do(r)
	if e != nil {
		return s, p.ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		switch resp.StatusCode {
		case 400:
			return s, p.ErrInvalid
		case 403:
			return s, p.ErrForbidden
		case 404:
			return s, p.ErrNotFound
		case 409:
			return s, p.ErrConflict
		}
		return s, p.ErrUnavailable
	}
	raw, e = io.ReadAll(io.LimitReader(resp.Body, 32769))
	if e != nil || len(raw) > 32768 || json.Unmarshal(raw, &s) != nil || s.Version != p.GroupVersion {
		return s, p.ErrUnavailable
	}
	if !p.ValidDelegationID(s.Operation) {
		return p.GroupStatus{}, p.ErrUnavailable
	}
	switch s.State {
	case "writing", "created", "succeeded", "rejected", "unknown", "observed":
	default:
		return p.GroupStatus{}, p.ErrUnavailable
	}
	want := op.ID
	if op.Action == "status" {
		want = op.Operation
	}
	if s.Operation != want {
		return p.GroupStatus{}, p.ErrUnavailable
	}
	return s, nil
}
