package port

import (
	"context"
	"encoding/json"
)

// DialoguePlanner translates a user's intent into scoped host tools. It has no
// execution capability, host credentials, or authority to select an origin.
type DialoguePlanner interface {
	Plan(context.Context, DialogueInput) (DialoguePlan, error)
}
type DialogueInput struct {
	Text    string           `json:"text"`
	Context json.RawMessage  `json:"context"`
	Tools   []ToolDefinition `json:"tools"`
}
type DialogueCall struct {
	Name     string `json:"name"`
	Argument string `json:"argument"`
}
type DialoguePlan struct {
	Calls          []DialogueCall `json:"calls"`
	Dispatch       bool           `json:"dispatch"`
	Clarification  string         `json:"clarification"`
	ReplacePending bool           `json:"replace_pending,omitempty"`
}
type DialogueFactory func(json.RawMessage) (DialoguePlanner, error)
