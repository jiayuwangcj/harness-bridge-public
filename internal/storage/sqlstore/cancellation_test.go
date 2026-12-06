package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
)

func TestTransactionCancellationPreservesContextAndUnrelatedRollbackErrors(t *testing.T) {
	db, e := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "store.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	s, e := New(t.Context(), db)
	if e != nil {
		t.Fatal(e)
	}
	for _, read := range []bool{false, true} {
		for _, cancelled := range []bool{false, true} {
			ctx, cancel := context.WithCancel(t.Context())
			callback := func(tx *sql.Tx, _ int64) error {
				if cancelled {
					cancel()
				}
				_ = tx.Rollback()
				return nil
			}
			var err error
			if read {
				err = s.readTransaction(ctx, callback)
			} else {
				err = s.transaction(ctx, callback)
			}
			cancel()
			if cancelled && !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation lost to rollback race: read=%t err=%v", read, err)
			}
			if !cancelled && !errors.Is(err, sql.ErrTxDone) {
				t.Fatalf("unrelated transaction error hidden: read=%t err=%v", read, err)
			}
		}
	}
}
