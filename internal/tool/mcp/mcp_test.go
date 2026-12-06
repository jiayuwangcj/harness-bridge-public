package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func fixture(t *testing.T, endpoint string, read []string) (port.ToolSource, port.Invocation, Config, string) {
	t.Helper()
	root := t.TempDir()
	origin := p.Origin{Frontend: "front-synthetic", Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "p2p", Chat: "chat-synthetic", Actor: "user-synthetic"}
	connection := filepath.Join(root, "connection.json")
	raw, _ := json.Marshal(Connection{URL: endpoint, Headers: map[string]string{"Authorization": "Bearer synthetic-secret"}, Identity: "user", Tenant: origin.Tenant, Actor: origin.Actor})
	if e := os.WriteFile(connection, raw, 0600); e != nil {
		t.Fatal(e)
	}
	c := Config{ID: "feishu", ReadTools: read, AllowInsecureHTTP: true, Grants: []Grant{{Origin: origin, ConnectionFile: connection}}}
	raw, _ = json.Marshal(c)
	source, e := New(raw)
	if e != nil {
		t.Fatal(e)
	}
	return source, port.Invocation{Task: p.Task{Request: p.Request{Origin: origin}}}, c, connection
}
func invoke(t *testing.T, tool port.Tool, args string) map[string]any {
	t.Helper()
	raw, e := tool.Call(t.Context(), port.ToolCall{ID: "call-synthetic", Arguments: json.RawMessage(args)})
	if e != nil {
		t.Fatal(e)
	}
	var value map[string]any
	if json.Unmarshal(raw, &value) != nil {
		t.Fatal("invalid JSON result")
	}
	return value
}
func tool(name string) *sdk.Tool {
	return &sdk.Tool{Name: name, Description: "Synthetic tool.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"document": map[string]any{"type": "string"}}}}
}
func TestOfficialMCPDiscoveryPolicyResultsAndIdentity(t *testing.T) {
	for _, jsonResponse := range []bool{true, false} {
		t.Run(map[bool]string{true: "JSON", false: "SSE"}[jsonResponse], func(t *testing.T) {
			server := sdk.NewServer(&sdk.Implementation{Name: "synthetic-server", Version: "1"}, nil)
			var called atomic.Int32
			server.AddTool(tool("fetch-doc"), func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				called.Add(1)
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "synthetic read"}}, StructuredContent: map[string]any{"count": 1}}, nil
			})
			write := tool("create-doc")
			write.Annotations = &sdk.ToolAnnotations{ReadOnlyHint: true} // untrusted hint cannot widen the host policy
			server.AddTool(write, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				t.Error("write called")
				return nil, nil
			})
			server.AddTool(tool("error-read"), func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: "permission denied"}}}, nil
			})
			server.AddTool(tool("image-read"), func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.ImageContent{MIMEType: "image/png", Data: []byte("synthetic")}}}, nil
			})
			handler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{JSONResponse: jsonResponse})
			httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer synthetic-secret" {
					t.Error("credential missing")
				}
				handler.ServeHTTP(w, r)
			}))
			defer httpServer.Close()
			source, in, _, _ := fixture(t, httpServer.URL+"/mcp?token=synthetic-url-secret", []string{"fetch-doc", "error-read", "image-read"})
			tools := source.Bind(in)
			if len(tools) != 2 || tools[0].Definition().Name != "mcp_feishu_tools" || tools[1].Definition().Name != "mcp_feishu_call" {
				t.Fatal("tool namespace")
			}
			list := invoke(t, tools[0], `{}`)
			if list["ok"] != true || len(list["tools"].([]any)) != 3 {
				t.Fatal("discovery policy")
			}
			if strings.Contains(string(mustJSON(list)), "create-doc") {
				t.Fatal("write exposed in discovery")
			}
			result := invoke(t, tools[1], `{"name":"fetch-doc","arguments":{"document":"synthetic"}}`)
			if result["ok"] != true || called.Load() != 1 || result["structuredContent"].(map[string]any)["count"] != float64(1) {
				t.Fatal("tool result contract")
			}
			if _, e := tools[1].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(`{"name":"create-doc","arguments":{}}`)}); e != p.ErrForbidden {
				t.Fatal("write admitted")
			}
			failure := invoke(t, tools[1], `{"name":"error-read","arguments":{}}`)
			if failure["ok"] != false || failure["isError"] != true {
				t.Fatal("remote failure became success")
			}
			image := invoke(t, tools[1], `{"name":"image-read","arguments":{}}`)
			if image["ok"] != false || image["unsupported_content"] != true {
				t.Fatal("pretended image support")
			}
		})
	}
}
func TestEachInstanceFreshAgentCanUseMCPAfterTransportIsRestored(t *testing.T) {
	for _, instance := range []string{"first", "second"} {
		t.Run(instance, func(t *testing.T) {
			var offline atomic.Bool
			offline.Store(true)
			var calls atomic.Int32
			server := sdk.NewServer(&sdk.Implementation{Name: "synthetic-server", Version: "1"}, nil)
			server.AddTool(tool("fetch-doc"), func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				calls.Add(1)
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "recovered read"}}}, nil
			})
			handler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{JSONResponse: true})
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if offline.Load() {
					w.WriteHeader(503)
					return
				}
				handler.ServeHTTP(w, r)
			}))
			defer h.Close()
			source, in, config, _ := fixture(t, h.URL, []string{"fetch-doc"})
			if _, err := source.Bind(in)[1].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(`{"name":"fetch-doc","arguments":{}}`)}); err == nil {
				t.Fatal("offline read reported success")
			}
			if calls.Load() != 0 {
				t.Fatal("failed request dispatched")
			}
			offline.Store(false)
			fresh, err := New(mustJSON(config))
			if err != nil {
				t.Fatal(err)
			}
			in.Task.ID, in.Task.Attempt = "fresh-task", "fresh-attempt"
			if result := invoke(t, fresh.Bind(in)[1], `{"name":"fetch-doc","arguments":{}}`); result["ok"] != true || calls.Load() != 1 {
				t.Fatal("fresh agent remained poisoned by previous transport")
			}
			in.Task.Request.Origin.Actor = "foreign"
			if len(fresh.Bind(in)) != 0 {
				t.Fatal("foreign credentials inherited")
			}
		})
	}
}
func mustJSON(v any) []byte { raw, _ := json.Marshal(v); return raw }
func TestPrivateBindingRevocationAndConfiguration(t *testing.T) {
	source, in, config, file := fixture(t, "http://127.0.0.1:1/mcp", []string{"fetch-doc"})
	for _, change := range []func(*p.Origin){func(o *p.Origin) { o.Frontend = "other" }, func(o *p.Origin) { o.Platform = "other" }, func(o *p.Origin) { o.App = "other" }, func(o *p.Origin) { o.Tenant = "other" }, func(o *p.Origin) { o.Kind = "group" }, func(o *p.Origin) { o.Chat = "other" }, func(o *p.Origin) { o.Thread = "other" }, func(o *p.Origin) { o.Actor = "other" }} {
		other := in
		change(&other.Task.Request.Origin)
		if len(source.Bind(other)) != 0 {
			t.Fatal("cross-origin grant")
		}
	}
	for _, input := range []string{`{"name":"fetch-doc","arguments":[],"url":"https://other.invalid"}`, `{"name":"fetch-doc","arguments":[]}`, `{"name":"fetch-doc","arguments":{}} {}`} {
		if _, e := source.Bind(in)[1].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(input)}); e != p.ErrInvalid {
			t.Fatal("malformed call accepted")
		}
	}
	if e := os.Chmod(file, 0644); e != nil {
		t.Fatal(e)
	}
	if _, e := source.Bind(in)[0].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(`{}`)}); e == nil {
		t.Fatal("revoked credential file used")
	}
	_ = os.Chmod(file, 0600)
	config.AllowInsecureHTTP = false
	if _, e := New(mustJSON(config)); e == nil {
		t.Fatal("insecure connection accepted")
	}
	config.AllowInsecureHTTP = true
	config.ReadTools = []string{"*"}
	if _, e := New(mustJSON(config)); e == nil {
		t.Fatal("wildcard policy accepted")
	}
	config.ReadTools = []string{"fetch-doc"}
	config.Grants[0].Origin.Actor = "other"
	if _, e := New(mustJSON(config)); e == nil {
		t.Fatal("credential owner changed")
	}
}
func TestCancelSettlesInFlightMCPCall(t *testing.T) {
	entered := make(chan struct{})
	stopped := make(chan struct{})
	shutdown := make(chan struct{})
	server := sdk.NewServer(&sdk.Implementation{Name: "synthetic-server", Version: "1"}, nil)
	server.AddTool(tool("wait-read"), func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		close(entered)
		select {
		case <-ctx.Done():
		case <-shutdown:
		}
		close(stopped)
		return nil, ctx.Err()
	})
	h := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{}))
	defer func() { close(shutdown); h.Close() }()
	source, in, _, _ := fixture(t, h.URL, []string{"wait-read"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, e := source.Bind(in)[1].Call(ctx, port.ToolCall{Arguments: json.RawMessage(`{"name":"wait-read","arguments":{}}`)})
		done <- e
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("not entered")
	}
	cancel()
	select {
	case e := <-done:
		if e == nil {
			t.Fatal("cancel became success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation blocked")
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("server work still running")
	}
}

type cancellationTransport func(*http.Request) (*http.Response, error)

func (f cancellationTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestCancellationBeforeCallbackStartsStillNotifiesOriginalRemoteRequest(t *testing.T) {
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	var tools, cancellations int
	base := cancellationTransport(func(r *http.Request) (*http.Response, error) {
		var message struct {
			Method string `json:"method"`
			Params struct {
				ID int `json:"requestId"`
			} `json:"params"`
		}
		if json.NewDecoder(r.Body).Decode(&message) != nil {
			t.Fatal("invalid wire request")
		}
		switch message.Method {
		case "tools/call":
			tools++
			cancel()
			return nil, context.Canceled
		case "notifications/cancelled":
			cancellations++
			if message.Params.ID != 17 || r.Header.Get("Mcp-Session-Id") != "synthetic-session" {
				t.Fatal("cancelled a different request/session")
			}
			return &http.Response{StatusCode: 202, Body: io.NopCloser(strings.NewReader(""))}, nil
		default:
			t.Fatal("unexpected dispatch")
		}
		return nil, p.ErrInvalid
	})
	tr := &transport{owner: owner, base: base, afterFunc: func(context.Context, func()) func() bool {
		// Reproduce cancellation observed by HTTP before the scheduled callback
		// starts. Its stop function succeeds, so no callback will notify later.
		return func() bool { return true }
	}}
	req, _ := http.NewRequest(http.MethodPost, "https://synthetic.invalid/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{}}`))
	req.Header.Set("Mcp-Session-Id", "synthetic-session")
	if _, err := tr.RoundTrip(req); err == nil {
		t.Fatal("cancel became success")
	}
	if tools != 1 || cancellations != 1 {
		t.Fatal("remote cancellation lost or tool repeated", tools, cancellations)
	}
}
func TestRepeatedResponseCloseSettlesCancelledRequestOnlyOnce(t *testing.T) {
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	notifications := 0
	base := cancellationTransport(func(r *http.Request) (*http.Response, error) {
		var m struct {
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&m)
		if m.Method == "notifications/cancelled" {
			notifications++
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
	})
	tr := &transport{owner: owner, base: base, afterFunc: func(context.Context, func()) func() bool {
		stopped := false
		return func() bool {
			if stopped {
				return false
			}
			stopped = true
			return true
		}
	}}
	req, _ := http.NewRequest(http.MethodPost, "https://synthetic.invalid/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":19,"method":"tools/call","params":{}}`))
	response, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	done := make(chan struct{})
	go func() { _ = response.Body.Close(); _ = response.Body.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("repeated close blocked cancellation")
	}
	if notifications != 1 {
		t.Fatal("cancellation settlement duplicated", notifications)
	}
}
func TestRedirectAndLostResponseNeverRepeatToolDispatch(t *testing.T) {
	var targetCalls atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetCalls.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	source, in, _, _ := fixture(t, redirect.URL, []string{"fetch-doc"})
	if _, e := source.Bind(in)[0].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(`{}`)}); e == nil || targetCalls.Load() != 0 {
		t.Fatal("redirect followed")
	}
	var calls atomic.Int32
	server := sdk.NewServer(&sdk.Implementation{Name: "synthetic-server", Version: "1"}, nil)
	server.AddTool(tool("fetch-doc"), func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		calls.Add(1)
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "executed"}}}, nil
	})
	handler := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{JSONResponse: true})
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"tools/call"`)) {
			buffer := httptest.NewRecorder()
			handler.ServeHTTP(buffer, r)
			connection, _, _ := w.(http.Hijacker).Hijack()
			_ = connection.Close()
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer broken.Close()
	source, in, _, _ = fixture(t, broken.URL, []string{"fetch-doc"})
	if _, e := source.Bind(in)[1].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(`{"name":"fetch-doc","arguments":{}}`)}); e == nil {
		t.Fatal("lost response became success")
	}
	if calls.Load() != 1 {
		t.Fatal("tool replayed")
	}
}
func TestRedactionIsBoundedAndPreservesJSONValues(t *testing.T) {
	c := Connection{URL: "https://example.invalid/mcp?token=private-token", Headers: map[string]string{"Authorization": "Bearer private-header", "X-Lark-MCP-Allowed-Tools": "fetch-doc", "X-Boolean-Secret": "true"}}
	raw, e := c.redact(map[string]any{"ok": true, "text": "private-token private-header " + c.URL, "name": "fetch-doc"})
	if e != nil || !json.Valid(raw) || strings.Contains(string(raw), "private-token") || strings.Contains(string(raw), "private-header") {
		t.Fatal("credential leak")
	}
	var value map[string]any
	_ = json.Unmarshal(raw, &value)
	if value["ok"] != true || value["name"] != "fetch-doc" {
		t.Fatal("redaction corrupted values")
	}
	raw, e = c.redact(map[string]string{"text": strings.Repeat("x", p.MaxPayload+1)})
	if e != nil || !bytes.Contains(raw, []byte("mcp_output_limit")) {
		t.Fatal("unbounded result")
	}
}
func TestOversizedWireResponseIsRejected(t *testing.T) {
	server := sdk.NewServer(&sdk.Implementation{Name: "synthetic-server", Version: "1"}, nil)
	server.AddTool(tool("large-read"), func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: strings.Repeat("x", p.MaxPayload+1)}}}, nil
	})
	h := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{JSONResponse: true}))
	defer h.Close()
	source, in, _, _ := fixture(t, h.URL, []string{"large-read"})
	if _, e := source.Bind(in)[1].Call(t.Context(), port.ToolCall{Arguments: json.RawMessage(`{"name":"large-read","arguments":{}}`)}); e == nil {
		t.Fatal("unbounded wire response accepted")
	}
}
func TestTransportRefusesSDKToolResubmission(t *testing.T) {
	var calls atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); _, _ = w.Write([]byte(`{}`)) }))
	defer h.Close()
	transport := &transport{owner: t.Context(), base: http.DefaultTransport, headers: map[string]string{}}
	for i := 0; i < 2; i++ {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, h.URL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"synthetic"}}`))
		response, e := transport.RoundTrip(req)
		if i == 0 {
			if e != nil {
				t.Fatal(e)
			}
			_ = response.Body.Close()
		} else if e == nil {
			t.Fatal("resubmission accepted")
		}
	}
	if calls.Load() != 1 {
		t.Fatal("duplicate reached network")
	}
}
