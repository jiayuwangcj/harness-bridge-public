// Package port owns the seams between policy, coordination, transport and execution.
// Implementations depend on these contracts; the contracts do not depend on adapters.
package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Submitter interface {
	Submit(context.Context, p.Request) (p.Task, error)
}
type Querier interface {
	Get(context.Context, string) (p.Task, error)
}

// TaskEventReader reads ordered, durable execution observations. Notifications
// must use this history rather than infer transitions from polling snapshots.
type TaskEventReader interface {
	Events(context.Context, string, int64) ([]p.Event, error)
}
type Controller interface {
	Control(context.Context, string, p.Control) (p.ControlReceipt, error)
}
type TaskClient interface {
	Submitter
	Querier
	Controller
}

type Policy interface {
	Authorize(context.Context, p.Principal, p.Request) error
}
type Authenticator interface {
	Authenticate(context.Context, string) (p.Principal, error)
}

// Invocation contains only an administrator-resolved workspace. Native handles
// remain opaque to the coordinator. Peers is nil in independent direct mode.
type Invocation struct {
	// Context is host-generated framing for a verified imported transcript.
	// Tools are immutable host-bound additions, never selected by chat paths.
	Context string
	// ResultInstructions is an optional host output contract, independent of
	// the provider and separate from untrusted imported conversation content.
	ResultInstructions string
	Tools              []Tool
	Task               p.Task
	Workspace          string
	Peers              TaskClient
	// Observe records provider-confirmed execution metadata while Execute is
	// active. It is synchronous and must not be retained after Execute returns.
	Observe func(p.Result) error
	// Activity records native liveness without exposing content or creating a
	// durable event for every token/tool heartbeat. It cannot extend run limits.
	Activity func() error
}

func (in Invocation) Prompt(text string) string {
	if in.Context == "" && in.ResultInstructions == "" {
		return text
	}
	return in.ResultInstructions + in.Context + "\n<hb_current_user_request>\n" + text + "\n</hb_current_user_request>"
}

type Provider interface {
	Descriptor() p.Provider
	Execute(context.Context, Invocation) (p.Outcome, error)
	// Control must acknowledge submission promptly; it must not wait for Execute.
	Control(context.Context, Invocation, p.Control) error
}

// Reconciler reads durable/native evidence for an existing invocation. It must
// never submit input, resume inference or repeat tools. Missing evidence is an
// error, not proof of failure. The executor alone commits terminal observations.
type Reconciler interface {
	Reconcile(context.Context, Invocation) (p.Outcome, error)
}
type ProviderFactory func([]byte) (Provider, error)

// Frontends own platform ingress and delivery; they use TaskClient regardless
// of whether the endpoint is a standalone node or a Hub.
type Frontend interface {
	ID() string
	Run(context.Context) error
}
type FrontendFactory func([]byte) (Frontend, error)
type Execution interface {
	Start(context.Context, p.Task) error
	Control(context.Context, p.Task, p.Control) (p.ControlReceipt, error)
	Events(context.Context) ([]p.Event, error)
	Ack(context.Context, p.Event) error
}
type DeliverySink interface {
	Deliver(context.Context, p.Delivery) error
}
type DeliveryQueue interface {
	Deliveries(context.Context) ([]p.Delivery, error)
	AckDelivery(context.Context, string) error
}

// Repository methods are atomic domain operations. No external API/provider call
// is allowed inside them. All implementations must pass the same contract suite.
type TaskRepository interface {
	Submit(context.Context, p.Principal, p.Request) (p.Task, error)
	Get(context.Context, string) (p.Task, error)
	Claim(context.Context, string, int64) (*p.Task, error)
	Assignments(context.Context, string, int64) ([]p.Task, error)
}
type NodeRepository interface {
	Register(context.Context, p.Node) (p.Node, error)
	Heartbeat(context.Context, string, int64) error
	Nodes(context.Context) ([]p.Node, error)
}
type EventRepository interface {
	Record(context.Context, string, int64, p.Event) error
	Events(context.Context, string, int64) ([]p.Event, error)
}
type ControlRepository interface {
	QueueControl(context.Context, string, p.Control) (p.ControlReceipt, error)
	Controls(context.Context, string, int64) ([]p.ControlReceipt, error)
	ControlAck(context.Context, string, int64, p.ControlReceipt) error
}
type DeliveryRepository interface {
	Deliveries(context.Context, string) ([]p.Delivery, error)
	AckDelivery(context.Context, string, string) error
}
type Repository interface {
	TaskRepository
	NodeRepository
	EventRepository
	ControlRepository
	DeliveryRepository
}
