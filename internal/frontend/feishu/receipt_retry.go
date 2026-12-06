package feishu

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type backgroundReceiptKey struct{}
type receiptSendError struct{ cause error }

func (e *receiptSendError) Error() string { return e.cause.Error() }
func (e *receiptSendError) Unwrap() error { return e.cause }

func (f *Frontend) backgroundReceiptOnce(ctx context.Context) error {
	return f.receiptOnce(context.WithValue(ctx, backgroundReceiptKey{}, true), nil)
}

// Back off only the failed message, durably. Explicit recovery can try the same
// receipt immediately; neither path changes the UUID or repeats its operation.
func (f *Frontend) deferReceipt(ctx context.Context, id string) error {
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var failures int
	err = tx.QueryRowContext(ctx, "SELECT failures FROM hb_feishu_reply_retries WHERE id=?", id).Scan(&failures)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	failures++
	deadline := time.Now().Add(time.Second * time.Duration(1<<min(failures-1, 5))).UnixMilli()
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_reply_retries(id,failures,retry_after) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET failures=excluded.failures,retry_after=excluded.retry_after", id, failures, deadline); err != nil {
		return err
	}
	return tx.Commit()
}
