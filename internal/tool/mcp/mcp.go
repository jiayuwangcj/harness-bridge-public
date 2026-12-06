// Package mcp adapts optional remote MCP services to the host tool port. No
// platform-specific routing, credentials or tool names enter the coordinator.
package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type Grant struct {
	Origin         p.Origin `json:"origin"`
	ConnectionFile string   `json:"connection_file"`
}
type Config struct {
	ID                string   `json:"id"`
	ReadTools         []string `json:"read_tools"`
	TimeoutSeconds    int      `json:"timeout_seconds,omitempty"`
	AllowInsecureHTTP bool     `json:"allow_insecure_http,omitempty"`
	Grants            []Grant  `json:"grants"`
}

// Connection is private, including URL paths/query strings. Identity describes
// the administrator-confirmed credential owner; no implicit bot->user conversion.
type Connection struct {
	URL      string            `json:"url"`
	Headers  map[string]string `json:"headers,omitempty"`
	Identity string            `json:"identity"` // user or service
	Tenant   string            `json:"tenant"`
	Actor    string            `json:"actor,omitempty"`
}
type source struct {
	config  Config
	allowed map[string]bool
}
type bound struct {
	source *source
	grant  Grant
	list   bool
}

var identifier = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,31}$`)

func decode(raw []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return p.ErrInvalid
	}
	return nil
}
func New(raw json.RawMessage) (port.ToolSource, error) {
	var c Config
	if decode(raw, &c) != nil || !identifier.MatchString(c.ID) || len(c.ReadTools) == 0 || len(c.ReadTools) > 100 || len(c.Grants) == 0 {
		return nil, p.ErrInvalid
	}
	if c.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 30
	}
	if c.TimeoutSeconds < 1 || c.TimeoutSeconds > 120 {
		return nil, p.ErrInvalid
	}
	s := &source{config: c, allowed: map[string]bool{}}
	for _, name := range c.ReadTools {
		if name == "" || len(name) > 128 || strings.ContainsAny(name, "*?\x00\r\n") || s.allowed[name] {
			return nil, p.ErrInvalid
		}
		s.allowed[name] = true
	}
	seen := map[p.Origin]bool{}
	for _, g := range c.Grants {
		if g.Origin.Validate() != nil || seen[g.Origin] {
			return nil, p.ErrInvalid
		}
		seen[g.Origin] = true
		if _, e := s.connection(g); e != nil {
			return nil, e
		}
	}
	return s, nil
}
func (s *source) connection(g Grant) (Connection, error) {
	var c Connection
	r, e := privatefile.Read(g.ConnectionFile)
	if e != nil {
		return c, e
	}
	if decode(r, &c) != nil || c.Tenant != g.Origin.Tenant {
		return c, p.ErrInvalid
	}
	if c.Identity != "user" && c.Identity != "service" {
		return c, p.ErrInvalid
	}
	if c.Identity == "user" && c.Actor != g.Origin.Actor {
		return c, p.ErrForbidden
	}
	u, e := url.Parse(c.URL)
	if e != nil || u.Host == "" || u.User != nil || u.Fragment != "" || (u.Scheme != "https" && !(s.config.AllowInsecureHTTP && u.Scheme == "http")) {
		return c, p.ErrInvalid
	}
	for k, v := range c.Headers {
		if k == "" || strings.ContainsAny(k+v, "\x00\r\n") {
			return c, p.ErrInvalid
		}
		switch strings.ToLower(k) {
		case "host", "content-length", "connection", "content-type", "accept", "mcp-session-id", "mcp-protocol-version":
			return c, p.ErrInvalid
		}
	}
	return c, nil
}
func (s *source) Bind(in port.Invocation) []port.Tool {
	for _, g := range s.config.Grants {
		if g.Origin == in.Task.Request.Origin {
			return []port.Tool{&bound{s, g, true}, &bound{s, g, false}}
		}
	}
	return nil
}
func (b *bound) Definition() port.ToolDefinition {
	name := "mcp_" + b.source.config.ID
	if b.list {
		return port.ToolDefinition{Name: name + "_tools", Description: "Discover currently available, host-allowed read tools and their exact input schemas from this bound MCP service. Do this before calling a tool; never invent names or parameters. Credentials and identity are host-controlled.", Parameters: json.RawMessage(`{"type":"object","properties":{"cursor":{"type":"string"}},"additionalProperties":false}`)}
	}
	return port.ToolDefinition{Name: name + "_call", Description: "Call one MCP read tool using the name and argument schema returned by the matching _tools tool. Host exact-name policy applies. No writes, credential selection, URL selection or automatic retries. Preserve ok=false as failure; do not claim unsupported attachments or approval workflows.", Parameters: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string"},"arguments":{"type":"object"}},"required":["name","arguments"],"additionalProperties":false}`)}
}

// transport bounds all responses, prohibits redirects at the client, and gates
// tools/call to one HTTP dispatch even if an SDK feature attempts resubmission.
// Cancelling the owner also prevents detached cleanup from blocking controls.
type transport struct {
	owner   context.Context
	base    http.RoundTripper
	headers map[string]string
	calls   atomic.Int32
	// Optional scheduler seam for reproducing cancellation-before-callback races.
	afterFunc func(context.Context, func()) func() bool
}
type responseBody struct {
	io.ReadCloser
	closeContext func()
}

func (b *responseBody) Close() error { b.closeContext(); return b.ReadCloser.Close() }

func (t *transport) RoundTrip(r *http.Request) (*http.Response, error) {
	var raw []byte
	var msg struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
	}
	if r.Body != nil {
		var err error
		raw, err = io.ReadAll(io.LimitReader(r.Body, p.MaxPayload+1))
		_ = r.Body.Close()
		if err != nil || len(raw) > p.MaxPayload || json.Unmarshal(raw, &msg) != nil {
			return nil, p.ErrInvalid
		}
	}
	isCleanup := r.Method == http.MethodDelete || msg.Method == "notifications/cancelled"
	if t.owner.Err() != nil && !isCleanup {
		return nil, p.ErrUnavailable
	}
	if msg.Method == "tools/call" && t.calls.Add(1) > 1 {
		return nil, p.ErrUnavailable
	}
	var requestContext context.Context
	var cancel context.CancelFunc
	stop := func() bool { return false }
	if isCleanup {
		// Cancellation/DELETE get a separate short budget so a compliant remote
		// server can stop its work after the owner's request context is cancelled.
		requestContext, cancel = context.WithTimeout(context.WithoutCancel(r.Context()), 500*time.Millisecond)
	} else {
		requestContext, cancel = context.WithCancel(r.Context())
		stop = context.AfterFunc(t.owner, cancel)
	}
	cleanup := func() { stop(); cancel() }
	request := r.Clone(requestContext)
	for k, v := range t.headers {
		request.Header.Set(k, v)
	}
	if raw != nil {
		request.Body = io.NopCloser(bytes.NewReader(raw))
		request.GetBody = nil
	}
	// An HTTP request can reach the remote tool even if cancellation makes the
	// SDK classify its write as rejected. Send an explicit protocol cancellation
	// for the captured request ID rather than relying on that classification.
	if msg.Method == "tools/call" && len(msg.ID) > 0 {
		finished := make(chan struct{})
		after := t.afterFunc
		if after == nil {
			after = context.AfterFunc
		}
		stopCancel := after(t.owner, func() { defer close(finished); t.cancelRemote(request, msg.ID) })
		previous := cleanup
		var settled sync.Once
		cleanup = func() {
			settled.Do(func() {
				if stopCancel() {
					// The owner may already be cancelled while its callback is only
					// scheduled. Stopping it must not suppress the remote notification.
					if t.owner.Err() != nil {
						t.cancelRemote(request, msg.ID)
					}
				} else {
					<-finished
				}
				previous()
			})
		}
	}
	response, err := t.base.RoundTrip(request)
	if err != nil {
		cleanup()
		return nil, p.ErrUnavailable
	}
	response.Body = &responseBody{http.MaxBytesReader(nil, response.Body, p.MaxPayload), cleanup}
	return response, nil
}
func (t *transport) cancelRemote(original *http.Request, id json.RawMessage) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "notifications/cancelled", "params": map[string]any{"requestId": id, "reason": "cancelled"}})
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, original.URL.String(), bytes.NewReader(body))
	if e != nil {
		return
	}
	req.Header = original.Header.Clone()
	response, e := t.base.RoundTrip(req)
	if e == nil && response != nil {
		_ = response.Body.Close()
	}
}
func (c Connection) redact(v any) (json.RawMessage, error) {
	raw, e := json.Marshal(v)
	if e != nil {
		return nil, p.ErrUnavailable
	}
	// Redact both plain and JSON-escaped values without exposing transport errors.
	secrets := []string{c.URL}
	for k, v := range c.Headers {
		if !strings.EqualFold(k, "X-Lark-MCP-Allowed-Tools") {
			secrets = append(secrets, v)
			if _, value, ok := strings.Cut(v, " "); ok {
				secrets = append(secrets, value)
			}
		}
	}
	if u, e := url.Parse(c.URL); e == nil {
		for _, values := range u.Query() {
			secrets = append(secrets, values...)
		}
		for _, part := range strings.Split(u.Path, "/") {
			if len(part) > 20 {
				secrets = append(secrets, part)
			}
		}
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if decoder.Decode(&value) != nil {
		return nil, p.ErrUnavailable
	}
	var sanitize func(any) any
	sanitize = func(v any) any {
		switch x := v.(type) {
		case string:
			for _, secret := range secrets {
				if secret != "" {
					x = strings.ReplaceAll(x, secret, "[redacted]")
				}
			}
			return x
		case []any:
			for i, v := range x {
				x[i] = sanitize(v)
			}
			return x
		case map[string]any:
			out := map[string]any{}
			for k, v := range x {
				out[sanitize(k).(string)] = sanitize(v)
			}
			return out
		default:
			return v
		}
	}
	raw, e = json.Marshal(sanitize(value))
	if e != nil {
		return nil, p.ErrUnavailable
	}
	if len(raw) > p.MaxPayload {
		return json.Marshal(map[string]any{"ok": false, "error": "mcp_output_limit", "hint": "Narrow the query or paginate."})
	}
	return json.RawMessage(raw), nil
}
func (b *bound) Call(ctx context.Context, call port.ToolCall) (json.RawMessage, error) {
	var list struct {
		Cursor string `json:"cursor"`
	}
	var input struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if b.list {
		if decode(call.Arguments, &list) != nil {
			return nil, p.ErrInvalid
		}
	} else {
		if decode(call.Arguments, &input) != nil || !json.Valid(input.Arguments) || !bytes.HasPrefix(bytes.TrimSpace(input.Arguments), []byte("{")) {
			return nil, p.ErrInvalid
		}
		if !b.source.allowed[input.Name] {
			return nil, p.ErrForbidden
		}
	}
	c, e := b.source.connection(b.grant)
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(b.source.config.TimeoutSeconds)*time.Second)
	defer cancel()
	base := http.DefaultTransport.(*http.Transport).Clone()
	defer base.CloseIdleConnections()
	// Credentials are sent only to the configured endpoint, never a redirect.
	httpClient := &http.Client{Transport: &transport{owner: ctx, base: base, headers: c.Headers}, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client := sdk.NewClient(&sdk.Implementation{Name: "harness-bridge", Version: "0.1.0"}, &sdk.ClientOptions{Capabilities: &sdk.ClientCapabilities{}, MultiRoundTrip: &sdk.MultiRoundTripOptions{Disabled: true}})
	session, e := client.Connect(ctx, &sdk.StreamableClientTransport{Endpoint: c.URL, HTTPClient: httpClient, MaxRetries: -1, DisableStandaloneSSE: true, MaxEventSize: p.MaxPayload}, &sdk.ClientSessionOptions{ProtocolVersion: "2025-06-18"})
	if e != nil {
		return nil, p.ErrUnavailable
	}
	defer session.Close()
	if b.list {
		result, e := session.ListTools(ctx, &sdk.ListToolsParams{Cursor: list.Cursor})
		if e != nil || result == nil {
			return nil, p.ErrUnavailable
		}
		tools := []map[string]any{}
		for _, tool := range result.Tools {
			if tool != nil && b.source.allowed[tool.Name] {
				tools = append(tools, map[string]any{"name": tool.Name, "description": tool.Description, "inputSchema": tool.InputSchema})
			}
		}
		return c.redact(map[string]any{"ok": true, "identity": c.Identity, "tools": tools, "next_cursor": result.NextCursor})
	}
	result, e := session.CallTool(ctx, &sdk.CallToolParams{Name: input.Name, Arguments: input.Arguments})
	if e != nil || result == nil {
		return nil, p.ErrUnavailable
	}
	content := []map[string]string{}
	unsupported := false
	for _, block := range result.Content {
		if text, ok := block.(*sdk.TextContent); ok {
			content = append(content, map[string]string{"type": "text", "text": text.Text})
		} else {
			unsupported = true
		}
	}
	if len(result.InputRequests) > 0 {
		return c.redact(map[string]any{"ok": false, "error": "mcp_user_interaction_unsupported"})
	}
	return c.redact(map[string]any{"ok": !result.IsError && !unsupported, "isError": result.IsError, "content": content, "structuredContent": result.StructuredContent, "unsupported_content": unsupported})
}
