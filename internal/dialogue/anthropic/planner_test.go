package anthropic

import (
	"encoding/json"
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
)

func TestPlannerUsesNamedToolNonThinkingAndNeverAcceptsTextAsAction(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		valid      bool
	}{
		{"plan", `{"stop_reason":"tool_use","content":[{"type":"tool_use","name":"hb_dialogue","input":{"calls":[{"name":"stop","argument":""}],"dispatch":false,"clarification":""}}]}`, true},
		{"text-only", `{"stop_reason":"end_turn","content":[{"type":"text","text":"已停止"}]}`, false},
		{"truncated", `{"stop_reason":"max_tokens","content":[{"type":"tool_use","name":"hb_dialogue","input":{"calls":[],"dispatch":true,"clarification":""}}]}`, false},
		{"extra-tool", `{"stop_reason":"tool_use","content":[{"type":"tool_use","name":"shell","input":{}}]}`, false},
		{"unknown-field", `{"stop_reason":"tool_use","content":[{"type":"tool_use","name":"hb_dialogue","input":{"calls":[],"dispatch":true,"clarification":"","origin":"forged"}}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.Header.Get("x-api-key") != "synthetic-api-key" {
					t.Error("missing auth")
				}
				var body struct {
					Thinking struct {
						Type string `json:"type"`
					} `json:"thinking"`
					ToolChoice struct{ Type, Name string } `json:"tool_choice"`
					System     string                      `json:"system"`
				}
				if json.NewDecoder(r.Body).Decode(&body) != nil || body.Thinking.Type != "disabled" || body.ToolChoice.Type != "tool" || body.ToolChoice.Name != "hb_dialogue" || !strings.Contains(body.System, "never execute") || !strings.Contains(body.System, "management_input_prefix") {
					t.Error("invalid planner contract")
				}
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			p := &planner{config: Config{Endpoint: s.URL, Model: "synthetic-model"}, key: "synthetic-api-key", http: s.Client()}
			result, e := p.Plan(t.Context(), port.DialogueInput{Text: "停止当前任务", Context: json.RawMessage(`{}`), Tools: []port.ToolDefinition{{Name: "stop"}}})
			if (e == nil) != tc.valid || calls != 1 {
				t.Fatal("incorrect result or retried", e)
			}
			if tc.valid && (len(result.Calls) != 1 || result.Calls[0].Name != "stop") {
				t.Fatal("lost tool call")
			}
		})
	}
}
func TestPlannerRefusesRedirectAndRedactsServiceFailure(t *testing.T) {
	targetCalls := 0
	target := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { targetCalls++ }))
	defer target.Close()
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
		_, _ = w.Write([]byte("secret-server-detail"))
	}))
	defer s.Close()
	client := s.Client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	p := &planner{config: Config{Endpoint: s.URL, Model: "test"}, key: "synthetic", http: client}
	_, e := p.Plan(t.Context(), port.DialogueInput{Text: "stop", Context: json.RawMessage(`{}`), Tools: []port.ToolDefinition{{Name: "stop"}}})
	if e == nil || strings.Contains(e.Error(), "secret") || targetCalls != 0 {
		t.Fatal("followed redirect or leaked response")
	}
}

func TestPlannerClassifiesUpstreamRejectionWithoutReplayOrPrivateDetail(t *testing.T) {
	for _, tc := range []struct {
		status     int
		body, code string
	}{
		{400, `{"error":{"message":"maximum context length exceeded; private-key"}}`, "provider_context_limit"},
		{401, `{"error":{"message":"private-key"}}`, "provider_authentication_failed"},
		{402, `{"error":{"message":"private-key"}}`, "provider_balance_insufficient"},
		{429, `{"error":{"message":"private-key"}}`, "provider_rate_limited"},
		{500, `private-key`, "provider_native_error"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			calls := 0
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			planner := &planner{config: Config{Endpoint: s.URL, Model: "synthetic"}, key: "synthetic", http: s.Client()}
			_, err := planner.Plan(t.Context(), port.DialogueInput{Text: "synthetic", Context: json.RawMessage(`{}`), Tools: []port.ToolDefinition{{Name: "status"}}})
			if !errors.Is(err, p.ErrUnavailable) || p.ExecutionCode(err) != tc.code || calls != 1 || strings.Contains(err.Error(), "private-key") {
				t.Fatal("wrong safe diagnosis or replay", err, calls)
			}
		})
	}
}
