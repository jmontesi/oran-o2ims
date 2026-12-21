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

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// CleanupInterval matches the hourly alarms cleanup.
const CleanupInterval = time.Hour

// Repository provides the operations required for job retention.
type Repository interface {
	GetPerformanceServiceConfiguration(context.Context) (*models.PerformanceServiceConfiguration, error)
	DeleteExpiredJobs(ctx context.Context, retentionDays int) (int64, bool, error)
}

// Worker applies the current retention policy to deprecated measurement jobs.
type Worker struct {
	Repository Repository
}

// RunCleanup reads the saved settings on every pass so updates take effect without a restart.
func (w *Worker) RunCleanup(ctx context.Context) error {
	config, err := w.Repository.GetPerformanceServiceConfiguration(ctx)
	if err != nil {
		return fmt.Errorf("read performance service configuration: %w", err)
	}
	deleted, ran, err := w.Repository.DeleteExpiredJobs(ctx, config.RetentionPeriod)
	if err != nil {
		return fmt.Errorf("delete expired measurement jobs: %w", err)
	}
	if !ran {
		slog.DebugContext(ctx, "Skipped measurement job cleanup because another replica holds the lock")
		return nil
	}
	slog.InfoContext(ctx, "Completed measurement job cleanup",
		slog.Int("retentionDays", config.RetentionPeriod), slog.Int64("deleted", deleted))
	return nil
}

// Start runs cleanup immediately and on each tick until the context is canceled.
func (w *Worker) Start(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := w.RunCleanup(ctx); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "Failed to clean up measurement jobs", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
