package codex

import "testing"

func TestTerminalOutputSourceDistinguishesAssistantFromProgramFallback(t *testing.T) {
	for _, status := range []string{"completed", "failed", "interrupted"} {
		for _, text := range []string{"", "HB 系统是模型写入正文的词语"} {
			turn := nativeTurn{ID: "turn", Status: status}
			want := "system"
			if text != "" {
				turn.Items = []nativeItem{{Type: "agentMessage", Text: text}}
				want = "model"
			}
			out, ok := terminal(turn, "thread", "model")
			if !ok || out.Result.OutputSource != want || out.Result.Validate() != nil {
				t.Fatal("native result attributed program fallback to the model")
			}
		}
	}
}
