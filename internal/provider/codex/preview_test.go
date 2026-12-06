package codex

import (
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/textstream"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"testing"
)

func TestOnlyVerifiedCommentaryStreamsAndFinalStaysSeparate(t *testing.T) {
	var out []p.Result
	s := commentaryPreview{thread: "thread", turn: "turn", stream: textstream.Stream{Observe: func(r p.Result) error { out = append(out, r); return nil }}}
	feed := func(method, thread, turn, id, phase, delta, text string) {
		t.Helper()
		raw, _ := json.Marshal(map[string]any{"threadId": thread, "turnId": turn, "itemId": id, "delta": delta, "item": nativeItem{ID: id, Type: "agentMessage", Phase: phase, Text: text}})
		if _, err := s.consume(rpcMessage{Method: method, Params: raw}); err != nil {
			t.Fatal(err)
		}
	}
	feed("item/agentMessage/delta", "thread", "turn", "unverified", "", "secret", ".")
	feed("item/started", "thread", "turn", "final", "final_answer", "", "")
	feed("item/agentMessage/delta", "thread", "turn", "final", "", "summary", "")
	feed("item/started", "other", "turn", "bad", "commentary", "", "")
	feed("item/agentMessage/delta", "thread", "turn", "bad", "", "foreign", "")
	if len(out) != 0 {
		t.Fatal("unverified/final text leaked")
	}
	feed("item/started", "thread", "turn", "comment", "commentary", "", "")
	feed("item/agentMessage/delta", "thread", "turn", "comment", "", "检查", "")
	feed("item/agentMessage/delta", "thread", "turn", "comment", "", "中", "")
	feed("item/completed", "thread", "turn", "comment", "commentary", "", "检查中\n完成")
	if len(out) != 2 || out[1].Preview.Text != "检查中\n完成" {
		t.Fatal("commentary did not coalesce")
	}
}
