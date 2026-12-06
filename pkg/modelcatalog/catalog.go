package modelcatalog

import (
	"strings"
	"unicode"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const Version = "hb.models.v1"

type Effort struct {
	Effort string `json:"reasoningEffort"`
}
type Entry struct {
	ID              string   `json:"id,omitempty"`
	Model           string   `json:"model"`
	Name            string   `json:"displayName,omitempty"`
	Default         bool     `json:"isDefault,omitempty"`
	DefaultEffort   string   `json:"defaultReasoningEffort,omitempty"`
	Efforts         []Effort `json:"supportedReasoningEfforts,omitempty"`
	EffortSource    string   `json:"effort_source,omitempty"`
	EffortFamily    string   `json:"effort_family,omitempty"`
	InputModalities []string `json:"inputModalities,omitempty"`
}
type Catalog struct {
	Version     string  `json:"catalog_version,omitempty"`
	Source      string  `json:"catalog_source,omitempty"`
	Selectable  bool    `json:"selection_available,omitempty"`
	Entitlement bool    `json:"catalog_is_entitlement"`
	Models      []Entry `json:"models"`
}

func token(v string) bool {
	if v == "" || len(v) > 64 {
		return false
	}
	for _, r := range v {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' && r != '-' {
			return false
		}
	}
	return true
}
func (c Catalog) Validate() error {
	if c.Version != "" && c.Version != Version || len(c.Models) > 1000 {
		return p.ErrUnavailable
	}
	seen := map[string]bool{}
	for _, m := range c.Models {
		if m.Model == "" || len(m.Model) > 256 || len(m.ID) > 256 || len(m.Name) > 512 || strings.IndexFunc(m.Model+m.ID+m.Name, unicode.IsControl) >= 0 || seen[strings.ToLower(m.Model)] || len(m.Efforts) > 16 {
			return p.ErrUnavailable
		}
		seen[strings.ToLower(m.Model)] = true
		efforts := map[string]bool{}
		for _, e := range m.Efforts {
			if !token(e.Effort) || efforts[e.Effort] {
				return p.ErrUnavailable
			}
			efforts[e.Effort] = true
		}
		if m.DefaultEffort != "" && !efforts[m.DefaultEffort] {
			return p.ErrUnavailable
		}
		if m.EffortFamily != "" && (m.Model != m.EffortFamily+"-"+m.DefaultEffort || effortRank(m.DefaultEffort) < 0) {
			return p.ErrUnavailable
		}
	}
	return nil
}
func Normalize(v string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || r == '-' || r == '_' || r == '.' {
			return -1
		}
		return unicode.ToLower(r)
	}, strings.TrimSpace(v))
}
func aliases(m Entry) []string {
	values := []string{m.Model, m.ID, m.Name}
	parts := strings.FieldsFunc(m.Model, func(r rune) bool { return r == '-' || r == '_' || unicode.IsSpace(r) })
	for i := 1; i < len(parts); i++ {
		values = append(values, strings.Join(parts[i:], "-"))
	}
	return values
}
func (c Catalog) Match(query string, exact bool) []Entry {
	query = strings.TrimSpace(query)
	if query == "" {
		return nil
	}
	var full, matches []Entry
	for _, m := range c.Models {
		if strings.EqualFold(query, m.Model) || !exact && m.ID != "" && strings.EqualFold(query, m.ID) {
			full = append(full, m)
		}
	}
	if len(full) > 0 || exact {
		return full
	}
	for _, m := range c.Models {
		for _, a := range aliases(m) {
			if a != "" && Normalize(a) == Normalize(query) {
				matches = append(matches, m)
				break
			}
		}
	}
	return matches
}
func (c Catalog) Search(query string) []Entry {
	if strings.TrimSpace(query) == "" {
		return append([]Entry(nil), c.Models...)
	}
	var out []Entry
	for _, m := range c.Models {
		for _, a := range aliases(m) {
			if a != "" && strings.Contains(Normalize(a), Normalize(query)) {
				out = append(out, m)
				break
			}
		}
	}
	return out
}
func (m Entry) ResolveEffort(value string) (string, bool) {
	if value == "" {
		return "", true
	}
	value = strings.ToLower(value)
	if value == "mid" {
		value = "medium"
	}
	for _, e := range m.Efforts {
		if strings.EqualFold(e.Effort, value) {
			return e.Effort, true
		}
	}
	return "", false
}
func (c Catalog) Select(selection p.ModelSelection, exact bool) (p.ModelSelection, error) {
	_, selected, err := c.Resolve(selection, exact)
	return selected, err
}

func (c Catalog) Resolve(selection p.ModelSelection, exact bool) (requested, selected p.ModelSelection, err error) {
	if err := c.Validate(); err != nil {
		return p.ModelSelection{}, p.ModelSelection{}, err
	}
	selection.Model = strings.TrimSpace(selection.Model)
	matches := c.Match(selection.Model, exact)
	if selection.Model == "" {
		for _, m := range c.Models {
			if m.Default {
				matches = append(matches, m)
			}
		}
	}
	if len(matches) == 1 {
		entry := matches[0]
		selection.Model = entry.Model
		if effort, ok := entry.ResolveEffort(selection.Effort); ok {
			selection.Effort = effort
			return selection, selection, nil
		}
		return c.nearest(selection, entry.EffortFamily, selection.Effort)
	}
	if len(matches) == 0 && selection.Model != "" {
		family, effort := selection.Model, selection.Effort
		if i := strings.LastIndexByte(selection.Model, '-'); i > 0 && effortRank(selection.Model[i+1:]) >= 0 {
			family = selection.Model[:i]
			if effort == "" {
				effort = selection.Model[i+1:]
			}
		}
		return c.nearest(selection, family, effort)
	}
	return p.ModelSelection{}, p.ModelSelection{}, p.ErrInvalid
}

func effortRank(effort string) int {
	switch strings.ToLower(effort) {
	case "low":
		return 0
	case "medium", "mid":
		return 1
	case "high":
		return 2
	case "xhigh":
		return 3
	case "max":
		return 4
	case "ultra":
		return 5
	}
	return -1
}

func (c Catalog) nearest(requested p.ModelSelection, family, effort string) (p.ModelSelection, p.ModelSelection, error) {
	wanted := effortRank(effort)
	if family == "" || wanted < 0 {
		return p.ModelSelection{}, p.ModelSelection{}, p.ErrInvalid
	}
	var selected p.ModelSelection
	var bestDistance, bestRank int
	for _, entry := range c.Models {
		if !strings.EqualFold(entry.EffortFamily, family) {
			continue
		}
		rank := effortRank(entry.DefaultEffort)
		distance := max(rank-wanted, wanted-rank)
		if selected.Model == "" || distance < bestDistance || distance == bestDistance && rank < bestRank {
			selected = p.ModelSelection{Model: entry.Model, Effort: entry.DefaultEffort}
			bestDistance, bestRank = distance, rank
		}
	}
	if selected.Model == "" {
		return p.ModelSelection{}, p.ModelSelection{}, p.ErrInvalid
	}
	return requested, selected, nil
}

func (c Catalog) Parse(words []string) ([]Entry, string) {
	if matches := c.Match(strings.Join(words, " "), false); len(matches) != 0 {
		return matches, ""
	}
	if len(words) > 1 {
		if matches := c.Match(strings.Join(words[:len(words)-1], " "), false); len(matches) != 0 {
			return matches, words[len(words)-1]
		}
	}
	return nil, ""
}
