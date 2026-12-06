package port

import (
	"context"
	"encoding/json"
)

// ToolDefinition is the model-visible contract. Credentials and host paths must
// never be included. A binding is resolved against the trusted parent invocation.
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}
type ToolCall struct {
	ID        string
	Arguments json.RawMessage
}
type Tool interface {
	Definition() ToolDefinition
	Call(context.Context, ToolCall) (json.RawMessage, error)
}

// ToolSource supplies only tools authorized for this invocation. Agents cannot
// select another origin, credential, workspace or identity through arguments.
type ToolSource interface{ Bind(Invocation) []Tool }
type ToolFactory func(json.RawMessage) (ToolSource, error)
