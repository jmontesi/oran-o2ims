/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

func (e *Engine) runTick(
	ctx context.Context,
	sub models.PerformanceSubscription,
	state map[SeriesKey]SeriesState,
) (map[SeriesKey]SeriesState, error) {
	if err := ctx.Err(); err != nil {
		return state, fmt.Errorf("reporter tick canceled: %w", err)
	}
	now := e.now()
	floor := e.collectionFloor(ctx)

	jobs, err := e.resolveJobs(ctx, sub)
	if err != nil {
		return state, err
	}
	batches, entries, err := e.buildQueries(ctx, sub, jobs, now, floor)
	if err != nil {
		return state, err
	}
	results, err := e.evaluateJobs(ctx, batches)
	if err != nil {
		return state, err
	}
	e.updateJobHealth(ctx, jobs, results)

	report, next, hasReport, err := e.buildReport(sub, jobs, entries, results, state, now)
	if err != nil {
		return state, err
	}
	if !hasReport {
		return next, nil
	}
	if err := ctx.Err(); err != nil {
		return state, fmt.Errorf("reporter tick canceled before delivery: %w", err)
	}
	if err := e.config.Delivery.Deliver(ctx, report); err != nil {
		return state, fmt.Errorf("deliver report for subscription %s: %w", sub.ID, err)
	}
	return next, nil
}

func (e *Engine) collectionFloor(ctx context.Context) time.Duration {
	if e.config.CollectionInterval == nil {
		return serviceconfig.DefaultIntervalFloor
	}
	floor, err := e.config.CollectionInterval(ctx)
	if err != nil {
		slog.WarnContext(ctx, "Failed to read ACM collection interval", slog.Any("error", err))
		return serviceconfig.DefaultIntervalFloor
	}
	if floor <= 0 {
		return serviceconfig.DefaultIntervalFloor
	}
	return floor
}

func (e *Engine) updateJobHealth(
	ctx context.Context,
	jobs []models.MeasurementJob,
	results map[uuid.UUID]thanos.Result,
) {
	for _, job := range jobs {
		result, found := results[job.ID]
		if !found || job.State != pm.ACTIVE {
			continue
		}
		status, ok := jobStatus(result.Health)
		if !ok || job.Status == status {
			continue
		}
		updated := job
		updated.Status = status
		if _, err := e.config.Repository.UpdateJob(ctx, updated, job.Version); err != nil {
			slog.DebugContext(ctx, "Failed to update job health",
				slog.String("jobId", job.ID.String()),
				slog.Any("error", err))
		}
	}
}

func jobStatus(health thanos.Health) (pm.JobStatus, bool) {
	switch health {
	case thanos.Running:
		return pm.RUNNING, true
	case thanos.Degraded:
		return pm.DEGRADED, true
	case thanos.Failed:
		return pm.FAILED, true
	default:
		return "", false
	}
}
