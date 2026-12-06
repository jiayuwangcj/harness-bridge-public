// Package registry provides composition-time extension points, not platform switches.
package registry

import (
	"encoding/json"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"sort"
	"sync"
)

type Providers struct {
	mu    sync.RWMutex
	items map[string]port.Provider
}

func New() *Providers { return &Providers{items: map[string]port.Provider{}} }
func (r *Providers) Register(provider port.Provider) error {
	d := provider.Descriptor()
	if d.ID == "" || len(d.Capabilities) == 0 {
		return p.ErrInvalid
	}
	seen := map[string]bool{}
	for _, c := range d.Capabilities {
		if c.ID == "" || c.Kind == "" || !json.Valid(c.InputSchema) || seen[c.ID] {
			return p.ErrInvalid
		}
		seen[c.ID] = true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.items[d.ID]; ok {
		return fmt.Errorf("%w: provider already registered", p.ErrConflict)
	}
	r.items[d.ID] = provider
	return nil
}
func (r *Providers) Resolve(target p.Target) (port.Provider, error) {
	r.mu.RLock()
	provider, ok := r.items[target.Provider]
	r.mu.RUnlock()
	if !ok {
		return nil, p.ErrUnsupported
	}
	for _, c := range provider.Descriptor().Capabilities {
		if c.ID == target.Capability {
			return provider, nil
		}
	}
	return nil, p.ErrUnsupported
}
func (r *Providers) Descriptors() []p.Provider {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := []p.Provider{}
	for _, item := range r.items {
		result = append(result, item.Descriptor())
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

type Factories struct {
	items map[string]port.ProviderFactory
}

func NewFactories() *Factories { return &Factories{items: map[string]port.ProviderFactory{}} }
func (f *Factories) Register(kind string, factory port.ProviderFactory) error {
	if kind == "" || factory == nil {
		return p.ErrInvalid
	}
	if _, ok := f.items[kind]; ok {
		return p.ErrConflict
	}
	f.items[kind] = factory
	return nil
}
func (f *Factories) Build(kind string, options []byte) (port.Provider, error) {
	factory, ok := f.items[kind]
	if !ok {
		return nil, p.ErrUnsupported
	}
	return factory(options)
}
