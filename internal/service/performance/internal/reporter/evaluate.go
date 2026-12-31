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
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

type jobQueries struct {
	Job     models.MeasurementJob
	Queries []thanos.Query
	Window  thanos.Window
}

type targetKey struct {
	objectClass  pm.ObjectClass
	objectID     uuid.UUID
	objectTypeID uuid.UUID
	definitionID uuid.UUID
}

func (e *Engine) resolveJobs(
	ctx context.Context, sub models.PerformanceSubscription,
) ([]models.MeasurementJob, error) {
	criteria := sub.Definition.SubscriptionCriteria.JobCriteria
	if criteria == nil || len(*criteria) == 0 {
		return e.listActiveJobs(ctx)
	}

	seen := make(map[uuid.UUID]struct{}, len(*criteria))
	jobs := make([]models.MeasurementJob, 0, len(*criteria))
	for _, id := range *criteria {
		if _, found := seen[id]; found {
			continue
		}
		seen[id] = struct{}{}
		job, err := e.config.Repository.GetJob(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("get job %s: %w", id, err)
		}
		if job.State == pm.ACTIVE {
			jobs = append(jobs, *job)
		}
	}
	return jobs, nil
}

func (e *Engine) listActiveJobs(ctx context.Context) ([]models.MeasurementJob, error) {
	var jobs []models.MeasurementJob
	request := repo.PageRequest{}
	seen := make(map[string]struct{})
	for {
		if _, found := seen[request.Next]; found {
			return nil, fmt.Errorf("list jobs: repeated page cursor")
		}
		seen[request.Next] = struct{}{}
		page, err := e.config.Repository.ListJobs(ctx, request)
		if err != nil {
			return nil, fmt.Errorf("list jobs: %w", err)
		}
		for _, job := range page.Items {
			if job.State == pm.ACTIVE {
				jobs = append(jobs, job)
			}
		}
		if page.Next == "" {
			return jobs, nil
		}
		request.Next = page.Next
	}
}

func (e *Engine) buildQueries(
	ctx context.Context,
	sub models.PerformanceSubscription,
	jobs []models.MeasurementJob,
	now time.Time,
	floor time.Duration,
) ([]jobQueries, map[uuid.UUID]pmdictionary.Entry, error) {
	measurementCriteria := uuidSet(sub.Definition.SubscriptionCriteria.MeasurementCriteria)
	resourceCriteria := uuidSet(sub.Definition.SubscriptionCriteria.ResourceCriteria)
	resourceTypeCriteria := uuidSet(sub.Definition.SubscriptionCriteria.ResourceTypeCriteria)
	entriesByID := make(map[uuid.UUID]pmdictionary.Entry)
	var batches []jobQueries

	for _, job := range jobs {
		entries, err := e.config.Catalog.Select(ctx, job.Definition.MeasurementSelectionCriteria)
		if err != nil {
			return nil, nil, fmt.Errorf("select measurements for job %s: %w", job.ID, err)
		}
		for _, entry := range entries {
			entriesByID[entry.Definition.PerformanceMeasureDefinitionId] = entry
		}

		step := secondsDuration(job.Definition.CollectionInterval)
		window := thanos.Window{
			Start:         now.Add(-maxDuration(step, floor)),
			End:           now,
			Step:          step,
			IntervalFloor: floor,
		}
		batch := jobQueries{Job: job, Window: window}
		seenTargets := make(map[targetKey]struct{})
		for _, entry := range entries {
			definitionID := entry.Definition.PerformanceMeasureDefinitionId
			if len(measurementCriteria) > 0 {
				if _, found := measurementCriteria[definitionID]; !found {
					continue
				}
			}
			targets, err := e.config.Resolver.Resolve(ctx, job.Definition.ResourceScopeCriteria, entry)
			if err != nil {
				return nil, nil, fmt.Errorf("resolve job %s definition %s: %w", job.ID, definitionID, err)
			}
			for _, target := range targets {
				if len(resourceCriteria) > 0 {
					if _, found := resourceCriteria[target.Object.ObjectId]; !found {
						continue
					}
				}
				if len(resourceTypeCriteria) > 0 {
					if _, found := resourceTypeCriteria[target.Object.ObjectTypeId]; !found {
						continue
					}
				}
				key := targetKey{
					objectClass:  target.Object.ObjectClass,
					objectID:     target.Object.ObjectId,
					objectTypeID: target.Object.ObjectTypeId,
					definitionID: definitionID,
				}
				if _, found := seenTargets[key]; found {
					continue
				}
				seenTargets[key] = struct{}{}

				// Availability is intentionally checked per target because
				// bindings can differ by collecting cluster. A job with D
				// definitions and T targets can therefore issue D*T Series
				// probes per tick. Batch or cache these probes if profiling
				// shows they dominate evaluation latency.
				availability, err := e.config.Catalog.CheckAvailability(
					ctx, entry, target.CollectingCluster, window.Start, window.End,
				)
				if err != nil {
					slog.WarnContext(ctx, "Measurement availability check failed",
						slog.String("definitionId", definitionID.String()),
						slog.String("objectId", target.Object.ObjectId.String()),
						slog.Any("error", err))
					availability = pmdictionary.Availability{Advertised: true}
				}
				if !availability.Advertised {
					continue
				}
				batch.Queries = append(batch.Queries, thanos.Query{
					Target:   target,
					Entry:    entry,
					Bindings: availability.Bindings,
				})
			}
		}
		if len(batch.Queries) > 0 {
			batches = append(batches, batch)
		}
	}
	return batches, entriesByID, nil
}

func (e *Engine) evaluateJobs(
	ctx context.Context, batches []jobQueries,
) (map[uuid.UUID]thanos.Result, error) {
	results := make(map[uuid.UUID]thanos.Result, len(batches))
	for _, batch := range batches {
		result, err := e.config.Evaluator.Evaluate(ctx, batch.Queries, batch.Window)
		if err != nil {
			return nil, fmt.Errorf("evaluate job %s: %w", batch.Job.ID, err)
		}
		results[batch.Job.ID] = result
	}
	return results, nil
}

func uuidSet(ids *[]uuid.UUID) map[uuid.UUID]struct{} {
	if ids == nil || len(*ids) == 0 {
		return nil
	}
	out := make(map[uuid.UUID]struct{}, len(*ids))
	for _, id := range *ids {
		out[id] = struct{}{}
	}
	return out
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
