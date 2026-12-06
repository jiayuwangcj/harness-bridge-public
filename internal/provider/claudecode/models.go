package claudecode

import "github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"

func (s *Provider) modelCatalog() modelcatalog.Catalog {
	c := modelcatalog.Catalog{Version: modelcatalog.Version, Source: "operator_configured_allowlist", Selectable: true, Models: []modelcatalog.Entry{}}
	for _, name := range s.config.Models {
		m := modelcatalog.Entry{Model: name, Name: name, Default: name == s.config.Model.Model, EffortSource: "runtime_configuration"}
		// These are SDK configuration values, not claims that every upstream
		// model will apply them. Actual effort still requires native evidence.
		for _, effort := range []string{"low", "medium", "high", "max"} {
			if validEffort(effort) {
				m.Efforts = append(m.Efforts, modelcatalog.Effort{Effort: effort})
			}
		}
		c.Models = append(c.Models, m)
	}
	return c
}
