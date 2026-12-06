package registry

import (
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type ToolConfig struct {
	Kind    string          `json:"kind"`
	Options json.RawMessage `json:"options"`
}

// ToolFactories is assembled by the application, never by the coordinator.
type ToolFactories map[string]port.ToolFactory

func (f ToolFactories) Build(config []ToolConfig) ([]port.ToolSource, error) {
	var sources []port.ToolSource
	for _, c := range config {
		factory, ok := f[c.Kind]
		if !ok {
			return nil, p.ErrUnsupported
		}
		source, err := factory(c.Options)
		if err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	return sources, nil
}

func BoundTools(sources []port.ToolSource, in port.Invocation) []port.Tool {
	all := append([]port.Tool(nil), in.Tools...)
	for _, source := range sources {
		all = append(all, source.Bind(in)...)
	}
	return all
}
