package nodelink

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/echo"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/registry"
)

func TestDelayedAcknowledgementsDoNotFloodAndReconnectReplaysUnackedJournal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	db, err := drivers.SQLite(ctx, filepath.Join(t.TempDir(), "journal.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	j, err := node.NewJournal(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	task := p.Task{ID: "synthetic-task", Attempt: "synthetic-attempt", Request: p.Request{Target: p.Target{Node: "test-node"}, Input: json.RawMessage(`{}`)}}
	if _, err = j.Accept(ctx, task); err != nil {
		t.Fatal(err)
	}
	for _, state := range []p.State{p.Running, p.Succeeded} {
		if err = j.Append(ctx, task.ID, state, nil); err != nil {
			t.Fatal(err)
		}
	}
	receipt, _, err := j.BeginControl(ctx, task, p.Control{ID: "synthetic-control", Kind: "cancel"})
	if err != nil {
		t.Fatal(err)
	}
	receipt.Status = "submitted"
	if err = j.FinishControl(ctx, receipt); err != nil {
		t.Fatal(err)
	}
	providers := registry.New()
	if err = providers.Register(&echo.Provider{ID: "echo"}); err != nil {
		t.Fatal(err)
	}
	executor, err := node.NewExecutor(ctx, "test-node", 1, providers, j, []node.LocalWorkspace{{ID: "work", Path: t.TempDir(), Resource: "worktree"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var events, controls atomic.Int32
	connections := make(chan *websocket.Conn, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, e := websocket.Accept(w, r, nil)
		if e != nil {
			return
		}
		defer conn.CloseNow()
		hello, e := read(ctx, conn)
		if e != nil {
			return
		}
		if e = send(ctx, conn, frame{Type: "welcome", Node: hello.Node, Epoch: 1}); e != nil {
			return
		}
		connections <- conn
		for {
			f, e := read(ctx, conn)
			if e != nil {
				return
			}
			switch f.Type {
			case "event":
				events.Add(1)
			case "control_ack":
				controls.Add(1)
			}
		}
	}))
	defer server.Close()
	connector := Connector{URL: "ws" + strings.TrimPrefix(server.URL, "http"), Token: "synthetic-token", Executor: executor}
	var latest *websocket.Conn
	for attempt := int32(1); attempt <= 2; attempt++ {
		link, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- connector.Connect(link) }()
		select {
		case latest = <-connections:
		case <-ctx.Done():
			t.Fatal("no connection")
		}
		deadline := time.Now().Add(time.Second)
		for events.Load() < 3*attempt || controls.Load() < attempt {
			if time.Now().After(deadline) {
				t.Fatal("journal not delivered")
			}
			time.Sleep(5 * time.Millisecond)
		}
		// More than three polling intervals without an ACK must not resend any
		// event/control. A new connection, however, must resend durable records.
		time.Sleep(350 * time.Millisecond)
		if events.Load() != 3*attempt || controls.Load() != attempt {
			t.Fatal("unacknowledged journal flooded connection", events.Load(), controls.Load())
		}
		if attempt == 2 {
			if err = send(ctx, latest, frame{Type: "event_stored", Epoch: 1, Event: &p.Event{TaskID: task.ID, Attempt: task.Attempt, Sequence: 3}}); err != nil {
				t.Fatal(err)
			}
			if err = send(ctx, latest, frame{Type: "control_stored", Epoch: 1, Control: &receipt}); err != nil {
				t.Fatal(err)
			}
			for {
				pending, e := j.Events(ctx)
				if e != nil {
					t.Fatal(e)
				}
				controlPending, e := j.ControlReceipts(ctx)
				if e != nil {
					t.Fatal(e)
				}
				if len(pending) == 0 && len(controlPending) == 0 {
					break
				}
				if ctx.Err() != nil {
					t.Fatal("acks not recorded")
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
		stop()
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("connection did not stop")
		}
	}
}
