package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	lark "github.com/larksuite/oapi-sdk-go/v3"
)

func TestPinnedCardkitSDKStreamingContract(t *testing.T) {
	paths := []string{}
	lastSequence := 0
	text := "第一行\n**Markdown**\n```go\nprintln(1)\n```"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"fake-stream-token","expire":7200}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer fake-stream-token" {
			t.Error("wrong application identity")
		}
		paths = append(paths, r.Method+" "+r.URL.Path)
		var b map[string]any
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
			t.Error(err)
		}
		switch r.URL.Path {
		case "/open-apis/cardkit/v1/cards":
			var card map[string]any
			if err := json.Unmarshal([]byte(b["data"].(string)), &card); err != nil {
				t.Error(err)
			}
			if b["type"] != "card_json" || card["schema"] != "2.0" || card["header"] != nil || card["config"].(map[string]any)["streaming_mode"] != true {
				t.Error("invalid stream card")
			}
			if card["body"].(map[string]any)["elements"].([]any)[0].(map[string]any)["content"] != text {
				t.Error("Markdown changed")
			}
			fmt.Fprint(w, `{"code":0,"data":{"card_id":"owned-card"}}`)
		case "/open-apis/im/v1/messages/anchor/reply":
			var card map[string]any
			_ = json.Unmarshal([]byte(b["content"].(string)), &card)
			if card["type"] != "card" || card["data"].(map[string]any)["card_id"] != "owned-card" || b["uuid"] != "stable-send" || b["reply_in_thread"] != true {
				t.Error("stream escaped original thread or card")
			}
			fmt.Fprint(w, `{"code":0,"data":{"message_id":"owned-message"}}`)
		case "/open-apis/cardkit/v1/cards/owned-card/elements/body/content", "/open-apis/cardkit/v1/cards/owned-card/settings":
			sequence := int(b["sequence"].(float64))
			if sequence <= lastSequence || b["uuid"] == "" {
				t.Error("bad stream operation order")
			}
			lastSequence = sequence
			if r.Method == http.MethodPut && b["content"] != text+"\n下一段" {
				t.Error("delta sent instead of cumulative text")
			}
			if r.Method == http.MethodPatch && !strings.Contains(b["settings"].(string), `"streaming_mode":false`) {
				t.Error("card not closed")
			}
			fmt.Fprint(w, `{"code":0}`)
		default:
			t.Errorf("unexpected stream path %s", r.URL.Path)
		}
	}))
	defer server.Close()
	api := lark.NewClient("stream-sdk-contract", "fake-secret", lark.WithOpenBaseUrl(server.URL), lark.WithLogger(quietLogger{}), lark.WithHttpClient(&http.Client{Timeout: time.Second, Transport: streamRoundTripper{base: http.DefaultTransport}}))
	s := streamTransport{create: api.Cardkit.V1.Card.Create, content: api.Cardkit.V1.CardElement.Content, settings: api.Cardkit.V1.Card.Settings, send: api.Im.Message.Reply}
	card, err := s.Create(t.Context(), text)
	if err != nil || card != "owned-card" {
		t.Fatal(err)
	}
	message, err := s.Send(t.Context(), p.Task{Request: p.Request{RequestID: "anchor", Origin: p.Origin{Thread: "topic"}}}, card, "stable-send")
	if err != nil || message != "owned-message" {
		t.Fatal(err)
	}
	if err = s.Update(t.Context(), card, text+"\n下一段", 1, "stable-update"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(t.Context(), card, 2, "stable-close"); err != nil {
		t.Fatal(err)
	}
	if len(paths) != 4 {
		t.Fatal("unexpected native retries", paths)
	}
}
func TestStreamSDKCannotRetryUnknownWrites(t *testing.T) {
	writes := 0
	transport := streamRoundTripper{base: artifactRoundTripFunc(func(r *http.Request) (*http.Response, error) { writes++; return nil, context.DeadlineExceeded })}
	ctx := streamContext(t.Context())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.invalid/open-apis/cardkit/v1/cards", strings.NewReader(`{}`))
	for range 3 {
		_, _ = transport.RoundTrip(req)
	}
	if writes != 1 {
		t.Fatal("stream write transport replayed mutation", writes)
	}
}
