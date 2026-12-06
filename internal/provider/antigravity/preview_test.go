package antigravity

import (
	"encoding/json"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestNativeResponsePreviewGatesTypeAndStepAndPreservesFinal(t *testing.T) {
	var observed []p.Result
	in := port.Invocation{Workspace: "/workspace", Task: p.Task{Attempt: "attempt"}, Observe: func(r p.Result) error { observed = append(observed, r); return r.Validate() }}
	var s streamState
	var conv conversation
	feed := func(raw string) {
		t.Helper()
		if err := s.consume([]byte(raw), in, &conv); err != nil {
			t.Fatal(err)
		}
	}
	feed(`{"event":"init","conversation_id":"conversation","init":{"cwd":"/workspace","model":"model"}}`)
	feed(`{"event":"step_update","step_update":{"step_index":1,"step_type":"thinking","text_delta":"hidden reasoning"}}`)
	feed(`{"event":"step_update","step_update":{"step_index":2,"step_type":"tool_call","text_delta":"private args"}}`)
	feed(`{"event":"step_update","step_update":{"step_type":"agent_response","text_delta":"ambiguous block"}}`)
	feed(`{"event":"step_update","step_update":{"step_index":3,"step_type":"agent_response","state":"ACTIVE","text_delta":"**正文"}}`)
	feed(`{"event":"step_update","step_update":{"step_index":3,"step_type":"agent_response","state":"DONE","text_delta":"**\n第二行\\n"}}`)
	feed(`{"event":"result","result":{"status":"SUCCESS","response":"最后总结\n原样\\n"}}`)
	if len(observed) != 3 || observed[2].Preview.Text != "**正文**\n第二行\\n" {
		t.Fatalf("unsafe/fragment preview: %+v", observed)
	}
	out := s.outcome(conv)
	var text struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(out.Result.Output, &text)
	if text.Text != "最后总结\n原样\\n" || out.Result.Preview != nil {
		t.Fatal("final summary mutated", text.Text)
	}
}
