/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package jobhistory

import (
	"context"
	"log/slog"
	"time"
)

// DefaultInterval is a suggested interval for periodic history reconciliation.
const DefaultInterval = 10 * time.Minute

// Worker reconciles measurement history for every stored job.
type Worker struct {
	Reconciler *Reconciler
}

// RunOnce reconciles every stored job.
func (w *Worker) RunOnce(ctx context.Context) error {
	return w.Reconciler.ReconcileAll(ctx)
}

// Start runs one pass immediately and then on each tick until the context is
// canceled. Failures are logged and retried on the next tick.
func (w *Worker) Start(ctx context.Context, interval time.Duration) {
	slog.InfoContext(ctx, "Starting measurement history reconciliation", slog.Duration("interval", interval))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := w.RunOnce(ctx); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "Failed to reconcile measurement history", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "Stopping measurement history reconciliation")
			return
		case <-ticker.C:
		}
	}
}
