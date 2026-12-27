/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package joblifecycle applies stored suspension windows to measurement jobs.
package joblifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// CheckInterval bounds how late a scheduled suspension or resumption runs.
// Hourly cleanup is too coarse for a lifecycle window; one minute keeps the
// scan cheap while making the delay small.
const CheckInterval = time.Minute

// Repository applies due lifecycle transitions.
type Repository interface {
	ApplyDueJobTransitions(ctx context.Context) (int, error)
}

// Worker applies stored suspension windows to jobs.
type Worker struct {
	Repository Repository
}

// RunOnce applies every due transition it can lock.
func (w *Worker) RunOnce(ctx context.Context) error {
	transitioned, err := w.Repository.ApplyDueJobTransitions(ctx)
	if err != nil {
		return fmt.Errorf("apply due job transitions: %w", err)
	}
	if transitioned > 0 {
		slog.InfoContext(ctx, "Applied scheduled job transitions", slog.Int("count", transitioned))
	}
	return nil
}

// Start runs one pass immediately and then on each tick until the context is
// canceled. Failures are logged and retried on the next tick.
func (w *Worker) Start(ctx context.Context, interval time.Duration) {
	slog.InfoContext(ctx, "Starting scheduled job transitions", slog.Duration("interval", interval))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := w.RunOnce(ctx); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "Failed to apply scheduled job transitions", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "Stopping scheduled job transitions")
			return
		case <-ticker.C:
		}
	}
}
