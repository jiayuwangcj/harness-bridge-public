package integration_test

import (
	"errors"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/migrate"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/sqlstore"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"testing"
)

func TestDirectToHubMigrationPreservesCompletedTaskAndDeliveryEvidence(t *testing.T) {
	ctx := t.Context()
	db := localDB(t)
	source, err := sqlstore.New(ctx, db)
	check(t, err)
	n, err := source.Register(ctx, descriptor("alpha"))
	check(t, err)
	r := request("frontend-a", "alpha", "compute", "test.compute.v1")
	r.Session = "native-scope"
	task, err := source.Submit(ctx, p.Principal{ID: "frontend-a", Role: "frontend"}, r)
	check(t, err)
	claimed, err := source.Claim(ctx, n.ID, n.Epoch)
	check(t, err)
	if claimed == nil {
		t.Fatal("not claimed")
	}
	for i, state := range []p.State{p.Accepted, p.Running, p.Succeeded} {
		var result *p.Result
		if state == p.Succeeded {
			result = &p.Result{Model: "synthetic-model"}
		}
		check(t, source.Record(ctx, n.ID, n.Epoch, p.Event{TaskID: task.ID, Attempt: task.Attempt, Sequence: int64(i + 1), State: state, Result: result}))
	}
	deliveries, err := source.Deliveries(ctx, "frontend-a")
	check(t, err)
	if len(deliveries) != 1 {
		t.Fatal("missing result")
	}
	check(t, source.AckDelivery(ctx, "frontend-a", deliveries[0].ID))
	targetDB := postgresDB(t)
	target, err := sqlstore.New(ctx, targetDB)
	check(t, err)
	report, err := migrate.DirectToHub(ctx, db, targetDB)
	check(t, err)
	if !report.Applied || report.Tables["hb_tasks"] != 1 || report.Tables["hb_deliveries"] != 1 {
		t.Fatal("incomplete migration")
	}
	copied, err := target.Get(ctx, task.ID)
	check(t, err)
	if copied.Attempt != task.Attempt || copied.State != p.Succeeded || p.Fingerprint(copied.Request) != p.Fingerprint(r) {
		t.Fatal("task identity or result changed")
	}
	remaining, err := target.Deliveries(ctx, "frontend-a")
	check(t, err)
	if len(remaining) != 0 {
		t.Fatal("acknowledged delivery became pending")
	}
	if _, err = migrate.DirectToHub(ctx, db, targetDB); !errors.Is(err, p.ErrConflict) {
		t.Fatal("overwrote populated Hub")
	}
}
func TestIdleControlPollingDoesNotWriteAdmissionClock(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			db := localDB(t)
			if backend == "postgres" {
				db = postgresDB(t)
			}
			store, err := sqlstore.New(t.Context(), db)
			check(t, err)
			n, err := store.Register(t.Context(), descriptor("idle"))
			check(t, err)
			var before, after int64
			check(t, db.QueryRowContext(t.Context(), "SELECT revision FROM hb_clock WHERE id=1").Scan(&before))
			for range 20 {
				_, err = store.Controls(t.Context(), n.ID, n.Epoch)
				check(t, err)
				_, err = store.Claim(t.Context(), n.ID, n.Epoch)
				check(t, err)
				_, err = store.Assignments(t.Context(), n.ID, n.Epoch)
				check(t, err)
			}
			check(t, db.QueryRowContext(t.Context(), "SELECT revision FROM hb_clock WHERE id=1").Scan(&after))
			if before != after {
				t.Fatal("empty polling still writes the control database")
			}
		})
	}
}
