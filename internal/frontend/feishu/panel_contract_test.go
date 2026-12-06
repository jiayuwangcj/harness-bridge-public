package feishu

import (
	"encoding/json"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// The Feishu server rejects action modules inside a column with 200410.
// Button components and nested column sets are supported there instead.
func TestColoredCardsRespectFeishuColumnComponentContract(t *testing.T) {
	task := p.Task{ID: "task", Attempt: "attempt", State: p.Running}
	tool, err := renderToolCard(p.CardContent{Text: "summary", Buttons: []p.CardButton{{Text: "Details", URL: "https://example.com"}}})
	if err != nil {
		t.Fatal(err)
	}
	cards := map[string]string{
		"status":     renderTaskStatus(task, true),
		"supplement": renderSupplement("prompt", supplement{Task: task, Text: "original text", Queue: true}, "waiting", true),
		"picker":     renderSessionPicker("prompt", sessionPrompt{Items: []p.SessionCandidate{{Title: "history", Choice: "opaque-choice"}}}, "waiting", true),
		"tool":       tool,
	}
	for name, raw := range cards {
		t.Run(name, func(t *testing.T) {
			var card any
			if json.Unmarshal([]byte(raw), &card) != nil {
				t.Fatal("invalid card")
			}
			buttons := 0
			var walk func(any, bool)
			walk = func(value any, inColumn bool) {
				switch v := value.(type) {
				case map[string]any:
					if v["tag"] == "column" {
						inColumn = true
					}
					if v["tag"] == "action" && inColumn {
						t.Fatal("Feishu rejects this module inside a column")
					}
					if v["tag"] == "button" {
						buttons++
					}
					for _, child := range v {
						walk(child, inColumn)
					}
				case []any:
					for _, child := range v {
						walk(child, inColumn)
					}
				}
			}
			walk(card, false)
			if buttons == 0 {
				t.Fatal("controls were discarded to avoid the schema error")
			}
		})
	}
}
