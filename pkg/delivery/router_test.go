package delivery

import (
	"context"
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"testing"
)

type testQueue struct {
	pending []p.Delivery
	acked   []string
}

func (q *testQueue) Deliveries(context.Context) ([]p.Delivery, error) { return q.pending, nil }
func (q *testQueue) AckDelivery(_ context.Context, id string) error {
	q.acked = append(q.acked, id)
	return nil
}

type testSink struct{ calls []string }

func (s *testSink) Deliver(_ context.Context, d p.Delivery) error {
	s.calls = append(s.calls, d.ID)
	if d.ID == "bad" {
		return errors.New("synthetic transport failure")
	}
	return nil
}
func TestFailedDeliveryPreservesSameOriginOrderAndDoesNotBlockOtherOrigins(t *testing.T) {
	a := p.Origin{Frontend: "f", App: "a", Tenant: "t", Chat: "c", Actor: "u"}
	b := a
	b.Thread = "other-topic"
	q := &testQueue{pending: []p.Delivery{{ID: "bad", Origin: a}, {ID: "same-origin-later", Origin: a}, {ID: "other-origin", Origin: b}}}
	s := new(testSink)
	n, e := (Worker{Queue: q, Sink: s}).Once(t.Context())
	if e == nil || n != 1 || len(q.acked) != 1 || q.acked[0] != "other-origin" || len(s.calls) != 2 {
		t.Fatal("failure crossed origin or lost ordering")
	}
}
