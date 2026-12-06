package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestEventHistoryReadSupportsLongTaskBacklog(t *testing.T) {
	events := make([]p.Event, 210)
	for i := range events {
		events[i] = p.Event{TaskID: "task", Attempt: "attempt", Sequence: int64(i + 1), State: p.Running, Result: &p.Result{Phase: "running", Progress: strings.Repeat("a", 6000)}}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/tasks/task/events" || r.URL.Query().Get("after") != "0" || r.Header.Get("Authorization") != "Bearer synthetic-token" {
			t.Error("event history request lost task/cursor/authentication")
		}
		_ = json.NewEncoder(w).Encode(events)
	}))
	defer server.Close()
	client, err := New(server.URL, "synthetic-token")
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.Events(t.Context(), "task", 0)
	if err != nil || len(got) != len(events) || got[len(got)-1].Sequence != int64(len(events)) {
		t.Fatal("long backlog lost pause/resume history", err)
	}
}

func TestEventHistoryReadRejectsPageBeyondRepositoryContract(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(make([]p.Event, 1001))
	}))
	defer server.Close()
	client, err := New(server.URL, "synthetic-token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Events(t.Context(), "task", 0); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("invalid event page accepted", err)
	}
}

func TestOrdinaryReadsRetainOriginalResponseLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(p.Task{ID: "task", Result: &p.Result{Progress: strings.Repeat("a", p.MaxPayload*4)}})
	}))
	defer server.Close()
	client, err := New(server.URL, "synthetic-token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Get(t.Context(), "task"); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("ordinary response limit changed", err)
	}
}
