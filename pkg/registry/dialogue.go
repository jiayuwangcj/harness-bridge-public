package registry

import (
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type DialogueConfig struct {
	Kind    string          `json:"kind"`
	Options json.RawMessage `json:"options"`
}
type DialogueFactories map[string]port.DialogueFactory

func (f DialogueFactories) Build(c *DialogueConfig) (port.DialoguePlanner, error) {
	if c == nil {
		return nil, nil
	}
	factory := f[c.Kind]
	if factory == nil {
		return nil, p.ErrUnsupported
	}
	return factory(c.Options)
}
