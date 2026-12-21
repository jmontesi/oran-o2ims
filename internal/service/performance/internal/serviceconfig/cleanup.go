/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package serviceconfig

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// CleanupInterval matches the hourly alarms cleanup.
const CleanupInterval = time.Hour

// CleanupRepository is the subset of the performance repository needed for retention.
type CleanupRepository interface {
	GetPerformanceServiceConfiguration(context.Context) (*models.PerformanceServiceConfiguration, error)
	DeleteExpiredJobs(ctx context.Context, retentionDays int) (int64, bool, error)
}

// Cleanup applies the current retention policy to deprecated measurement jobs.
type Cleanup struct {
	Repository CleanupRepository
}

// RunCleanup reads the saved settings on every pass so updates take effect without a restart.
func (c *Cleanup) RunCleanup(ctx context.Context) error {
	config, err := c.Repository.GetPerformanceServiceConfiguration(ctx)
	if err != nil {
		return fmt.Errorf("read performance service configuration: %w", err)
	}
	deleted, ran, err := c.Repository.DeleteExpiredJobs(ctx, config.RetentionPeriod)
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
func (c *Cleanup) Start(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := c.RunCleanup(ctx); err != nil && ctx.Err() == nil {
			slog.ErrorContext(ctx, "Failed to clean up measurement jobs", slog.Any("error", err))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
