// Package nodelink supplies the outbound, authenticated node transport. Task
// execution is delegated to port.Execution and never occurs in a socket reader.
package nodelink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type frame struct {
	QueryID     string            `json:"query_id,omitempty"`
	Agent       *p.AgentOperation `json:"agent,omitempty"`
	AgentResult *p.AgentResponse  `json:"agent_result,omitempty"`
	ErrorCode   string            `json:"error_code,omitempty"`
	Version     string            `json:"version"`
	Type        string            `json:"type"`
	Epoch       int64             `json:"epoch,omitempty"`
	Node        *p.Node           `json:"node,omitempty"`
	Task        *p.Task           `json:"task,omitempty"`
	Event       *p.Event          `json:"event,omitempty"`
	Control     *p.ControlReceipt `json:"control,omitempty"`
}

func read(ctx context.Context, c *websocket.Conn) (frame, error) {
	var f frame
	_, raw, err := c.Read(ctx)
	if err != nil {
		return f, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&f); err != nil || f.Version != p.Version {
		return f, p.ErrInvalid
	}
	if decoder.Decode(new(any)) != io.EOF {
		return f, p.ErrInvalid
	}
	return f, nil
}
func send(ctx context.Context, c *websocket.Conn, f frame) error {
	f.Version = p.Version
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.Write(writeCtx, websocket.MessageText, b)
}

type Hub struct {
	Store       port.Repository
	Auth        port.Authenticator
	mu          sync.Mutex
	connections map[string]*connection
}
type connection struct {
	done    <-chan struct{}
	cancel  context.CancelFunc
	conn    *websocket.Conn
	epoch   int64
	node    p.Node
	pending map[string]chan frame
}

// Disconnect revokes a live transport generation; it never releases task claims.
func (h *Hub) Disconnect(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if connection := h.connections[id]; connection != nil {
		connection.cancel()
	}
}

func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || scheme != "Bearer" {
		http.Error(w, "forbidden", 403)
		return
	}
	who, err := h.Auth.Authenticate(r.Context(), token)
	if err != nil || who.Role != "node" {
		http.Error(w, "forbidden", 403)
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	c.SetReadLimit(p.MaxPayload * 2)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	helloCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	hello, err := read(helloCtx, c)
	stop()
	if err != nil || hello.Type != "hello" || hello.Node == nil || hello.Node.ID != who.ID {
		return
	}
	n, err := h.Store.Register(ctx, *hello.Node)
	if err != nil {
		return
	}
	active := &connection{cancel: cancel, done: ctx.Done(), conn: c, epoch: n.Epoch, node: n, pending: map[string]chan frame{}}
	h.mu.Lock()
	if h.connections == nil {
		h.connections = map[string]*connection{}
	}
	if old := h.connections[n.ID]; old != nil {
		old.cancel()
	}
	h.connections[n.ID] = active
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		if h.connections[n.ID] == active {
			delete(h.connections, n.ID)
		}
		h.mu.Unlock()
	}()
	if err = send(ctx, c, frame{Type: "welcome", Node: &n, Epoch: n.Epoch}); err != nil {
		return
	}
	acks := make(chan frame, 128)
	readErr := make(chan error, 1)
	go func() { readErr <- h.receive(ctx, c, n, acks) }()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		// Acknowledgements/control are bounded and never queued behind execution.
		select {
		case f := <-acks:
			if send(ctx, c, f) != nil {
				return
			}
			continue
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-readErr:
			return
		case f := <-acks:
			if send(ctx, c, f) != nil {
				return
			}
		case <-ticker.C:
			if h.flush(ctx, c, n) != nil {
				return
			}
		}
	}
}
func (h *Hub) receive(ctx context.Context, c *websocket.Conn, n p.Node, acks chan<- frame) error {
	handlers := map[string]func(frame) (*frame, error){
		"heartbeat": func(_ frame) (*frame, error) {
			return &frame{Type: "heartbeat_stored", Epoch: n.Epoch}, h.Store.Heartbeat(ctx, n.ID, n.Epoch)
		},
		"event": func(f frame) (*frame, error) {
			if f.Event == nil {
				return nil, p.ErrInvalid
			}
			if err := h.Store.Record(ctx, n.ID, n.Epoch, *f.Event); err != nil {
				return nil, err
			}
			return &frame{Type: "event_stored", Event: f.Event}, nil
		},
		"control_ack": func(f frame) (*frame, error) {
			if f.Control == nil {
				return nil, p.ErrInvalid
			}
			if err := h.Store.ControlAck(ctx, n.ID, n.Epoch, *f.Control); err != nil {
				return nil, err
			}
			return &frame{Type: "control_stored", Control: f.Control}, nil
		},
		"agent_response": func(f frame) (*frame, error) {
			h.mu.Lock()
			active := h.connections[n.ID]
			if active != nil && active.epoch == n.Epoch {
				if ch := active.pending[f.QueryID]; ch != nil {
					select {
					case ch <- f:
					default:
					}
				}
			}
			h.mu.Unlock()
			return nil, nil
		},
	}
	for {
		f, err := read(ctx, c)
		if err != nil {
			return err
		}
		if f.Epoch != n.Epoch {
			return p.ErrStale
		}
		handle, ok := handlers[f.Type]
		if !ok {
			return p.ErrInvalid
		}
		ack, err := handle(f)
		if err != nil {
			return err
		}
		if ack != nil {
			ack.Epoch = n.Epoch
			select {
			case acks <- *ack:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}
func (h *Hub) flush(ctx context.Context, c *websocket.Conn, n p.Node) error {
	controls, err := h.Store.Controls(ctx, n.ID, n.Epoch)
	if err != nil {
		return err
	}
	for _, control := range controls {
		task, err := h.Store.Get(ctx, control.TaskID)
		if err != nil {
			return err
		}
		if err := send(ctx, c, frame{Type: "control", Epoch: n.Epoch, Task: &task, Control: &control}); err != nil {
			return err
		}
	}
	for i := int64(0); i < n.Slots; i++ {
		task, err := h.Store.Claim(ctx, n.ID, n.Epoch)
		if err != nil {
			return err
		}
		if task == nil {
			break
		}
	}
	assignments, err := h.Store.Assignments(ctx, n.ID, n.Epoch)
	if err != nil {
		return err
	}
	for _, task := range assignments {
		if err := send(ctx, c, frame{Type: "assignment", Epoch: n.Epoch, Task: &task}); err != nil {
			return err
		}
	}
	return nil
}

type Connector struct {
	HTTPClient   *http.Client
	URL          string
	Token        string
	Executor     *node.Executor
	OnConnection func(bool)
}

func (c *Connector) Run(ctx context.Context) error {
	delay := 100 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return nil
		}
		err := c.Connect(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if c.OnConnection != nil {
			c.OnConnection(false)
		}
		if errors.Is(err, p.ErrInvalid) {
			return err
		}
		wait := delay + time.Duration(rand.Int64N(int64(delay/2)+1))
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		if delay < 5*time.Second {
			delay *= 2
		}
	}
}
func (c *Connector) Connect(ctx context.Context) error {
	u, err := url.Parse(c.URL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "ws" && u.Scheme != "wss" {
		return p.ErrInvalid
	}
	headers := http.Header{}
	headers.Set("Authorization", "Bearer "+c.Token)
	conn, response, err := websocket.Dial(ctx, c.URL, &websocket.DialOptions{HTTPHeader: headers, HTTPClient: c.HTTPClient})
	if response != nil && response.Body != nil {
		defer response.Body.Close()
	}
	if err != nil {
		return p.ErrUnavailable
	}
	defer conn.CloseNow()
	conn.SetReadLimit(p.MaxPayload * 2)
	if err := send(ctx, conn, frame{Type: "hello", Node: &c.Executor.Node}); err != nil {
		return err
	}
	helloCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	welcome, err := read(helloCtx, conn)
	stop()
	if err != nil {
		return err
	}
	if welcome.Type != "welcome" || welcome.Node == nil || welcome.Node.ID != c.Executor.Node.ID || welcome.Epoch < 1 {
		return p.ErrInvalid
	}
	generation := welcome.Epoch
	if c.OnConnection != nil {
		c.OnConnection(true)
	}
	linkCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	readErr := make(chan error, 1)
	var lastRead atomic.Int64
	lastRead.Store(time.Now().UnixNano())
	go func() { readErr <- c.receive(linkCtx, conn, generation, &lastRead) }()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	heartbeat := time.NewTicker(5 * time.Second)
	defer heartbeat.Stop()
	// WebSocket delivery is ordered/reliable for this connection. Replaying the
	// whole unacknowledged outbox every poll floods a slow Hub with duplicates
	// and delays the very acknowledgements needed to drain it. Reconnection
	// creates fresh watermarks and replays the durable, still-unacked journal.
	sentEvents := map[string]int64{}
	sentControls := map[string]bool{}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-readErr:
			return err
		case <-heartbeat.C:
			if err := send(ctx, conn, frame{Type: "heartbeat", Epoch: generation}); err != nil {
				return err
			}
		case <-ticker.C:
			if time.Since(time.Unix(0, lastRead.Load())) > 20*time.Second {
				return p.ErrUnavailable
			}
			controls, err := c.Executor.Journal.ControlReceipts(ctx)
			if err != nil {
				return err
			}
			for _, receipt := range controls {
				key := p.Fingerprint(receipt)
				if sentControls[key] {
					continue
				}
				if err := send(ctx, conn, frame{Type: "control_ack", Epoch: generation, Control: &receipt}); err != nil {
					return err
				}
				sentControls[key] = true
			}
			events, err := c.Executor.Events(ctx)
			if err != nil {
				return err
			}
			for _, event := range events {
				key := p.Key(event.TaskID, event.Attempt)
				if event.Sequence <= sentEvents[key] {
					continue
				}
				if err := send(ctx, conn, frame{Type: "event", Epoch: generation, Event: &event}); err != nil {
					return err
				}
				sentEvents[key] = event.Sequence
			}
		}
	}
}
func (c *Connector) receive(ctx context.Context, conn *websocket.Conn, generation int64, lastRead *atomic.Int64) error {
	handlers := map[string]func(frame) error{
		"heartbeat_stored": func(frame) error { return nil },
		"assignment": func(f frame) error {
			if f.Task == nil {
				return p.ErrInvalid
			}
			return c.Executor.Start(ctx, *f.Task)
		},
		"control": func(f frame) error {
			if f.Task == nil || f.Control == nil {
				return p.ErrInvalid
			}
			go func() {
				controlCtx, cancel := context.WithTimeout(c.Executor.Context(), 5*time.Second)
				defer cancel()
				_, _ = c.Executor.Control(controlCtx, *f.Task, f.Control.Control)
			}()
			return nil
		},
		"agent_request": func(f frame) error {
			if f.Agent == nil || f.QueryID == "" {
				return p.ErrInvalid
			}
			go func() {
				query, stop := context.WithTimeout(ctx, 20*time.Second)
				defer stop()
				out, e := c.Executor.Manage(query, *f.Agent, "")
				result := frame{Type: "agent_response", Epoch: generation, QueryID: f.QueryID, AgentResult: &out}
				if e != nil {
					result.AgentResult = nil
					result.ErrorCode = "unavailable"
					for _, known := range []error{p.ErrInvalid, p.ErrForbidden, p.ErrConflict, p.ErrNotFound, p.ErrUnsupported} {
						if errors.Is(e, known) {
							result.ErrorCode = known.Error()
							break
						}
					}
				}
				_ = send(query, conn, result)
			}()
			return nil
		},
		"event_stored": func(f frame) error {
			if f.Event == nil {
				return p.ErrInvalid
			}
			return c.Executor.Ack(ctx, *f.Event)
		},
		"control_stored": func(f frame) error {
			if f.Control == nil {
				return p.ErrInvalid
			}
			return c.Executor.Journal.AckControl(ctx, *f.Control)
		},
	}
	for {
		f, err := read(ctx, conn)
		if err != nil {
			return err
		}
		lastRead.Store(time.Now().UnixNano())
		if f.Epoch != 0 && f.Epoch != generation {
			return p.ErrStale
		}
		handler, ok := handlers[f.Type]
		if !ok {
			return p.ErrInvalid
		}
		if err := handler(f); err != nil {
			return err
		}
	}
}
