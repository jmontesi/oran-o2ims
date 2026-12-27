/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package jobretention removes deprecated measurement jobs after their retention period.
package jobretention

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// CleanupInterval matches the hourly alarms cleanup.
const CleanupInterval = time.Hour

// Repository provides the operations required for job retention.
type Repository interface {
	DeleteExpiredJobs(ctx context.Context) (int64, bool, error)
}

// Worker applies the current retention policy to deprecated measurement jobs.
type Worker struct {
	Repository Repository
}

// RunCleanup runs one pass using the retention policy stored in PostgreSQL.
func (w *Worker) RunCleanup(ctx context.Context) error {
	deleted, ran, err := w.Repository.DeleteExpiredJobs(ctx)
	if err != nil {
		return fmt.Errorf("delete expired measurement jobs: %w", err)
	}
	if !ran {
		slog.DebugContext(ctx, "Skipped measurement job cleanup because another replica holds the lock")
		return nil
	}
	slog.InfoContext(ctx, "Completed measurement job cleanup", slog.Int64("deleted", deleted))
	return nil
}

// Start runs cleanup immediately and on each tick until the context is canceled.
func (w *Worker) Start(ctx context.Context, interval time.Duration) {
	slog.InfoContext(ctx, "Starting measurement job cleanup", slog.Duration("interval", interval))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := w.RunCleanup(ctx); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "Failed to clean up measurement jobs", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "Stopping measurement job cleanup")
			return
		case <-ticker.C:
		}
	}
}
