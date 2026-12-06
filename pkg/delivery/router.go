// Package delivery supplies the outgoing frontend extension point. A retry of
// delivery never calls TaskClient.Submit or a provider. Sinks must deduplicate by
// Delivery.ID because delivery and acknowledgement can fail independently.
package delivery

import (
	"context"
	"sync"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Router struct {
	mu    sync.RWMutex
	sinks map[string]port.DeliverySink
}

func New() *Router { return &Router{sinks: map[string]port.DeliverySink{}} }
func (r *Router) Register(frontend string, sink port.DeliverySink) error {
	if frontend == "" || sink == nil {
		return p.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.sinks[frontend]; ok {
		return p.ErrConflict
	}
	r.sinks[frontend] = sink
	return nil
}
func (r *Router) Deliver(ctx context.Context, result p.Delivery) error {
	r.mu.RLock()
	sink, ok := r.sinks[result.Origin.Frontend]
	r.mu.RUnlock()
	if !ok {
		return p.ErrUnavailable
	}
	return sink.Deliver(ctx, result)
}

type Worker struct {
	Queue port.DeliveryQueue
	Sink  port.DeliverySink
}

func (w Worker) Once(ctx context.Context) (int, error) {
	results, err := w.Queue.Deliveries(ctx)
	if err != nil {
		return 0, err
	}
	sent := 0
	var first error
	blocked := map[p.Origin]bool{}
	for _, result := range results {
		if blocked[result.Origin] {
			continue
		}
		if err := w.Sink.Deliver(ctx, result); err != nil {
			if first == nil {
				first = err
			}
			blocked[result.Origin] = true
			continue
		}
		if err := w.Queue.AckDelivery(ctx, result.ID); err != nil {
			if first == nil {
				first = err
			}
			blocked[result.Origin] = true
			continue
		}
		sent++
	}
	return sent, first
}
