// Package direct connects the same coordinator and executor without a Hub link.
package direct

import (
	"context"
	"errors"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/node"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
)

type Runner struct {
	Store    port.Repository
	Executor *node.Executor
}

func (r Runner) Run(ctx context.Context) (result error) {
	defer func() {
		if ctx.Err() != nil && errors.Is(result, ctx.Err()) {
			result = nil
		}
	}()
	n, err := r.Store.Register(ctx, r.Executor.Node)
	if err != nil {
		return err
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	heartbeat := time.NewTicker(5 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-heartbeat.C:
			if err := r.Store.Heartbeat(ctx, n.ID, n.Epoch); err != nil {
				return err
			}
		case <-tick.C:
			controls, err := r.Store.Controls(ctx, n.ID, n.Epoch)
			if err != nil {
				return err
			}
			for _, c := range controls {
				t, err := r.Store.Get(ctx, c.TaskID)
				if err != nil {
					return err
				}
				go func() {
					controlCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					_, _ = r.Executor.Control(controlCtx, t, c.Control)
				}()
			}
			receipts, err := r.Executor.Journal.ControlReceipts(ctx)
			if err != nil {
				return err
			}
			for _, c := range receipts {
				if err := r.Store.ControlAck(ctx, n.ID, n.Epoch, c); err != nil {
					return err
				}
				if err := r.Executor.Journal.AckControl(ctx, c); err != nil {
					return err
				}
			}
			events, err := r.Executor.Events(ctx)
			if err != nil {
				return err
			}
			for _, e := range events {
				if err := r.Store.Record(ctx, n.ID, n.Epoch, e); err != nil {
					return err
				}
				if err := r.Executor.Ack(ctx, e); err != nil {
					return err
				}
			}
			for i := int64(0); i < n.Slots; i++ {
				t, err := r.Store.Claim(ctx, n.ID, n.Epoch)
				if err != nil {
					return err
				}
				if t == nil {
					break
				}
			}
			assignments, err := r.Store.Assignments(ctx, n.ID, n.Epoch)
			if err != nil {
				return err
			}
			for _, t := range assignments {
				if err := r.Executor.Start(ctx, t); err != nil {
					return err
				}
			}
		}
	}
}
