// Package httpapi adapts the task contract to authenticated HTTP JSON. Chat
// adapters are clients of this API; no platform-specific payload enters it.
package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/jiayuwangcj/harness-bridge-public/internal/coordinator"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type API struct {
	Artifacts port.ArtifactGateway
	Service   *coordinator.Service
	Auth      port.Authenticator
	Manager   port.AgentManager
}

func (a *API) Handler() *http.ServeMux {
	mux := http.NewServeMux()
	if a.Artifacts != nil {
		mux.Handle(a.Artifacts.PublicPath(), a.Artifacts.PublicHandler())
		mux.HandleFunc("POST /v1/artifacts", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
			var op p.ArtifactPublication
			if decode(w, r, &op) != nil || who.Role != "frontend" || op.Origin.Frontend != who.ID {
				fail(w, p.ErrForbidden)
				return
			}
			task, err := a.Service.Get(r.Context(), who, op.Task)
			if err != nil {
				fail(w, err)
				return
			}
			status, err := a.Artifacts.Publish(r.Context(), op, task)
			if err != nil {
				fail(w, err)
				return
			}
			write(w, 200, status)
		}))
	}
	mux.HandleFunc("POST /v1/cluster/status", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		var op p.ClusterOperation
		if decode(w, r, &op) != nil {
			fail(w, p.ErrInvalid)
			return
		}
		snapshot, err := a.Service.InspectCluster(r.Context(), who, op)
		if err != nil {
			fail(w, err)
			return
		}
		write(w, 200, snapshot)
	}))
	mux.HandleFunc("POST /v1/agent", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		var op p.AgentOperation
		if decode(w, r, &op) != nil || op.Version != p.AgentVersion || op.ID == "" || len(op.ID) > 256 || who.Role != "frontend" || op.Origin.Frontend != who.ID || op.Session == "" {
			fail(w, p.ErrInvalid)
			return
		}
		request := p.Request{Version: p.Version, RequestID: op.ID, Origin: op.Origin, Target: op.Target, Workspace: op.Workspace, WorkspacePath: op.WorkspacePath, Session: op.Session, Input: json.RawMessage(`{}`)}
		if request.Validate() != nil {
			fail(w, p.ErrInvalid)
			return
		}
		if err := a.Service.Policy.Authorize(r.Context(), who, request); err != nil {
			fail(w, err)
			return
		}
		queries, ok := a.Service.Store.(port.AgentTasks)
		if op.Action == "session_busy" {
			if !ok {
				fail(w, p.ErrUnsupported)
				return
			}
			busy, e := queries.SessionBusy(r.Context(), request)
			if e != nil {
				fail(w, e)
				return
			}
			raw, _ := json.Marshal(map[string]bool{"busy": busy})
			write(w, 200, p.AgentResponse{Version: p.AgentVersion, Data: raw})
			return
		}
		if op.Action == "tasks_page" {
			pager, ok := a.Service.Store.(port.AgentTaskPager)
			if !ok {
				fail(w, p.ErrUnsupported)
				return
			}
			var args struct {
				After int64 `json:"after"`
				Until int64 `json:"until"`
			}
			d := json.NewDecoder(bytes.NewReader(op.Arguments))
			d.DisallowUnknownFields()
			if d.Decode(&args) != nil || d.Decode(new(any)) != io.EOF {
				fail(w, p.ErrInvalid)
				return
			}
			page, e := pager.ListTaskPage(r.Context(), request, args.After, args.Until)
			if e != nil {
				fail(w, e)
				return
			}
			raw, _ := json.Marshal(page)
			write(w, 200, p.AgentResponse{Version: p.AgentVersion, Data: raw})
			return
		}
		if op.Action == "ps" {
			if !ok {
				fail(w, p.ErrUnsupported)
				return
			}
			tasks, e := queries.ListTasks(r.Context(), request)
			if e != nil {
				fail(w, e)
				return
			}
			raw, _ := json.Marshal(tasks)
			write(w, 200, p.AgentResponse{Version: p.AgentVersion, Data: raw})
			return
		}
		if op.Action == "bind" || op.Action == "reset" || op.Action == "session_select" {
			if !ok {
				fail(w, p.ErrUnsupported)
				return
			}
			busy, e := queries.SessionBusy(r.Context(), request)
			if e != nil {
				fail(w, e)
				return
			}
			if busy {
				fail(w, p.ErrConflict)
				return
			}
		}
		if a.Manager == nil {
			fail(w, p.ErrUnsupported)
			return
		}
		value, e := a.Manager.Manage(r.Context(), op, "")
		if e != nil {
			fail(w, e)
			return
		}
		write(w, 200, value)
	}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		write(w, http.StatusOK, map[string]string{"protocol": p.Version})
	})
	mux.HandleFunc("POST /v1/tasks", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		var request p.Request
		if err := decode(w, r, &request); err != nil {
			fail(w, err)
			return
		}
		t, err := a.Service.Submit(r.Context(), who, request)
		if err != nil {
			fail(w, err)
			return
		}
		write(w, http.StatusAccepted, t)
	}))
	mux.HandleFunc("GET /v1/tasks/{id}", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		t, err := a.Service.Get(r.Context(), who, r.PathValue("id"))
		if err != nil {
			fail(w, err)
			return
		}
		write(w, http.StatusOK, t)
	}))
	mux.HandleFunc("POST /v1/tasks/{id}/controls", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		var c p.Control
		if err := decode(w, r, &c); err != nil {
			fail(w, err)
			return
		}
		receipt, err := a.Service.Control(r.Context(), who, r.PathValue("id"), c)
		if err != nil {
			fail(w, err)
			return
		}
		write(w, http.StatusAccepted, receipt)
	}))
	mux.HandleFunc("GET /v1/tasks/{id}/events", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		if _, err := a.Service.Get(r.Context(), who, r.PathValue("id")); err != nil {
			fail(w, err)
			return
		}
		after, err := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		if err != nil && r.URL.Query().Get("after") != "" || after < 0 {
			fail(w, p.ErrInvalid)
			return
		}
		events, err := a.Service.Store.Events(r.Context(), r.PathValue("id"), after)
		if err != nil {
			fail(w, err)
			return
		}
		write(w, http.StatusOK, events)
	}))
	mux.HandleFunc("GET /v1/deliveries", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		if who.Role != "frontend" {
			fail(w, p.ErrForbidden)
			return
		}
		d, err := a.Service.Store.Deliveries(r.Context(), who.ID)
		if err != nil {
			fail(w, err)
			return
		}
		write(w, http.StatusOK, d)
	}))
	mux.HandleFunc("POST /v1/deliveries/{id}/ack", a.auth(func(w http.ResponseWriter, r *http.Request, who p.Principal) {
		if who.Role != "frontend" {
			fail(w, p.ErrForbidden)
			return
		}
		if err := a.Service.Store.AckDelivery(r.Context(), who.ID, r.PathValue("id")); err != nil {
			fail(w, err)
			return
		}
		write(w, http.StatusOK, map[string]bool{"acked": true})
	}))
	return mux
}
func (a *API) auth(next func(http.ResponseWriter, *http.Request, p.Principal)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		prefix, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || prefix != "Bearer" {
			fail(w, p.ErrForbidden)
			return
		}
		who, err := a.Auth.Authenticate(r.Context(), token)
		if err != nil {
			fail(w, p.ErrForbidden)
			return
		}
		next(w, r, who)
	}
}
func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, p.MaxPayload))
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return p.ErrInvalid
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return p.ErrInvalid
	}
	return nil
}
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

var codes = map[error]int{p.ErrQueueFull: 429, p.ErrInvalid: 400, p.ErrForbidden: 403, p.ErrNotFound: 404, p.ErrConflict: 409, p.ErrUnavailable: 503, p.ErrUnsupported: 422, p.ErrStale: 409}

func fail(w http.ResponseWriter, err error) {
	for key, status := range codes {
		if errors.Is(err, key) {
			write(w, status, map[string]string{"error": key.Error()})
			return
		}
	}
	write(w, 500, map[string]string{"error": "internal_error"})
}
