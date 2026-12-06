package modelcatalog

import (
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"testing"
)

func directory() Catalog {
	return Catalog{Models: []Entry{
		{Model: "gpt-8.1-sun", Name: "GPT 8.1 Sun", Default: true, DefaultEffort: "medium", Efforts: []Effort{{"medium"}, {"high"}}},
		{Model: "gpt-8.2-sun", Name: "GPT 8.2 Sun", Efforts: []Effort{{"low"}, {"high"}}},
		{Model: "deepseek-flash", Efforts: []Effort{{"high"}}},
		{Model: "deepseek-flash[1m]"},
	}}
}
func TestDirectoryAliasesNeverChooseANewerVersion(t *testing.T) {
	c := directory()
	for _, query := range []string{"8.2 sun", "GPT82SUN", "8_2_sun", "gpt-8.2-sun", "GPT 8.2 Sun"} {
		v, err := c.Select(p.ModelSelection{Model: query, Effort: "HIGH"}, false)
		if err != nil || v.Model != "gpt-8.2-sun" || v.Effort != "high" {
			t.Fatal("version alias failed", query, err)
		}
	}
	for _, query := range []string{"sun", "8.9 sun", "latest", ""} {
		_, err := c.Select(p.ModelSelection{Model: query, Effort: "high"}, false)
		if query == "" {
			if err != nil {
				t.Fatal(err)
			}
			continue
		}
		if !errors.Is(err, p.ErrInvalid) {
			t.Fatal("guessed an absent/ambiguous model", query)
		}
	}
	if _, err := c.Select(p.ModelSelection{Model: "8.2 sun"}, true); err == nil {
		t.Fatal("exact offer was reinterpreted as alias")
	}
	replacement := Catalog{Models: []Entry{{Model: "replacement", ID: "gpt-8.0-sun", Name: "GPT 8.0 Sun"}}}
	if _, err := replacement.Select(p.ModelSelection{Model: "gpt-8.0-sun"}, true); err == nil {
		t.Fatal("canonical offer was rebound through another model's native ID")
	}
	if v, err := c.Select(p.ModelSelection{Model: "deepseek-flash"}, true); err != nil || v.Model != "deepseek-flash" {
		t.Fatal("context variant overrode exact ID")
	}
}

func TestNearestEffortStaysWithinAdvertisedFamily(t *testing.T) {
	var c Catalog
	for model, efforts := range map[string][]string{"flash-a": {"high", "low"}, "flash-b": {"xhigh"}} {
		for _, effort := range efforts {
			c.Models = append(c.Models, Entry{Model: model + "-" + effort, EffortFamily: model, DefaultEffort: effort, Efforts: []Effort{{Effort: effort}}})
		}
	}
	for _, test := range []struct {
		requested, selected p.ModelSelection
	}{
		{p.ModelSelection{Model: "flash-a-low", Effort: "xhigh"}, p.ModelSelection{Model: "flash-a-high", Effort: "high"}},
		{p.ModelSelection{Model: "flash-a-high", Effort: "medium"}, p.ModelSelection{Model: "flash-a-low", Effort: "low"}},
		{p.ModelSelection{Model: "flash-a-max"}, p.ModelSelection{Model: "flash-a-high", Effort: "high"}},
		{p.ModelSelection{Model: "flash-a", Effort: "high"}, p.ModelSelection{Model: "flash-a-high", Effort: "high"}},
		{p.ModelSelection{Model: "flash-a-high"}, p.ModelSelection{Model: "flash-a-high"}},
	} {
		requested, selected, err := c.Resolve(test.requested, true)
		if err != nil || requested != test.requested || selected != test.selected {
			t.Fatalf("selection %v = %v/%v/%v", test.requested, requested, selected, err)
		}
	}
	for _, selection := range []p.ModelSelection{{Model: "flash-a-low", Effort: "turbo"}, {Model: "flash-c-xhigh"}} {
		if _, err := c.Select(selection, true); !errors.Is(err, p.ErrInvalid) {
			t.Fatalf("unsupported request switched models: %v/%v", selection, err)
		}
	}
}
func TestEffortAndMalformedCatalogRejectWithoutFallback(t *testing.T) {
	c := directory()
	if v, e := c.Select(p.ModelSelection{Model: "8.1 sun", Effort: "mid"}, false); e != nil || v.Effort != "medium" {
		t.Fatal("supported effort alias rejected")
	}
	for _, v := range []p.ModelSelection{{Model: "8.2 sun", Effort: "medium"}, {Model: "deepseek-flash[1m]", Effort: "high"}} {
		if _, e := c.Select(v, false); !errors.Is(e, p.ErrInvalid) {
			t.Fatal("fabricated supported effort")
		}
	}
	for _, mutate := range []func(*Catalog){
		func(c *Catalog) { c.Models = append(c.Models, c.Models[0]) },
		func(c *Catalog) { c.Models[0].Model = "" },
		func(c *Catalog) { c.Models[0].Efforts = append(c.Models[0].Efforts, Effort{"high"}) },
		func(c *Catalog) { c.Models[0].DefaultEffort = "missing" },
		func(c *Catalog) { c.Models[0].Name = "hidden\ncontrol" },
	} {
		bad := directory()
		mutate(&bad)
		if bad.Validate() == nil {
			t.Fatal("malformed directory accepted")
		}
	}
}
func TestMultiwordSearchAndAmbiguity(t *testing.T) {
	c := directory()
	items, effort := c.Parse([]string{"8.2", "sun", "high"})
	if len(items) != 1 || items[0].Model != "gpt-8.2-sun" || effort != "high" {
		t.Fatal("multiword selection lost")
	}
	items, effort = c.Parse([]string{"sun", "high"})
	if len(items) != 2 || effort != "high" {
		t.Fatal("ambiguous choices not preserved")
	}
	if len(c.Search("8.2")) != 1 || len(c.Search("sun")) != 2 {
		t.Fatal("catalog search mismatch")
	}
	c.Models = append(c.Models, Entry{Model: "sun"})
	if v, e := c.Select(p.ModelSelection{Model: "sun"}, false); e != nil || v.Model != "sun" {
		t.Fatal("exact ID must take precedence over aliases")
	}
}
