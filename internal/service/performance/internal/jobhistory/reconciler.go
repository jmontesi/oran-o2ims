/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package jobhistory reconciles the measurement pairs a job should currently
// measure with its stored collected-measurement history.
package jobhistory

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

// Repository provides the job and history operations needed by the reconciler.
type Repository interface {
	ListJobs(ctx context.Context, request repo.PageRequest) (repo.Page[models.MeasurementJob], error)
	GetJob(ctx context.Context, id uuid.UUID) (*models.MeasurementJob, error)
	ListCollectedMeasurements(ctx context.Context, jobID uuid.UUID) ([]models.CollectedMeasurement, error)
	SaveCollectedMeasurement(ctx context.Context, m models.CollectedMeasurement) error
}

// Catalog expands a job's measurement selection criteria into definitions.
type Catalog interface {
	Select(ctx context.Context, criteria pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error)
}

// Reconciler aligns collected-measurement history with current catalog and
// inventory results. It never changes job definitions or lifecycle state.
type Reconciler struct {
	Repository Repository
	Catalog    Catalog
	Resolver   resolver.ScopeResolver
	Now        func() time.Time

	mu sync.Mutex
}

type measurementKey struct {
	objectTypeID uuid.UUID
	definitionID uuid.UUID
}

// ReconcileJob reconciles one job. The caller supplies the job it already has.
func (r *Reconciler) ReconcileJob(ctx context.Context, job models.MeasurementJob) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reconcileJob(ctx, job.ID, r.now())
}

// ReconcileAll reconciles every stored job, including jobs without
// subscriptions. It uses one observation timestamp for the whole pass and
// continues after per-job failures so one bad job does not block the rest.
func (r *Reconciler) ReconcileAll(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if ctx.Err() != nil {
		return nil
	}
	observedAt := r.now()
	var errs []error
	request := repo.PageRequest{}
	seenCursors := make(map[string]struct{})

	for {
		if ctx.Err() != nil {
			return nil
		}
		if _, found := seenCursors[request.Next]; found {
			return errors.Join(append(errs, fmt.Errorf("repeated job page cursor %q", request.Next))...)
		}
		seenCursors[request.Next] = struct{}{}

		page, err := r.Repository.ListJobs(ctx, request)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return errors.Join(append(errs, fmt.Errorf("list jobs: %w", err))...)
		}
		for _, job := range page.Items {
			if ctx.Err() != nil {
				return nil
			}
			if err := r.reconcileJob(ctx, job.ID, observedAt); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				errs = append(errs, err)
			}
		}
		if page.Next == "" {
			break
		}
		request = repo.PageRequest{Next: page.Next}
	}

	return errors.Join(errs...)
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// reconcileJob runs without taking r.mu so ReconcileAll can hold it across a
// complete scan. It re-reads the job so a caller's stale snapshot cannot
// resurrect a suspended or deprecated job's history.
func (r *Reconciler) reconcileJob(ctx context.Context, jobID uuid.UUID, observedAt time.Time) error {
	job, err := r.Repository.GetJob(ctx, jobID)
	if err != nil {
		return fmt.Errorf("get job %s: %w", jobID, err)
	}
	return r.reconcileJobState(ctx, *job, observedAt)
}

func (r *Reconciler) reconcileJobState(
	ctx context.Context, job models.MeasurementJob, observedAt time.Time,
) error {
	desired := make(map[measurementKey]struct{})
	removalAt := observedAt

	if job.State == pm.ACTIVE {
		var err error
		desired, err = r.desiredPairs(ctx, job)
		if err != nil {
			return fmt.Errorf("resolve job %s: %w", job.ID, err)
		}
	} else if job.LastActiveAt != nil {
		// Suspension records when evaluation actually stopped. Deprecation
		// preserves that timestamp, so it is the best removal time available.
		removalAt = *job.LastActiveAt
	}

	history, err := r.Repository.ListCollectedMeasurements(ctx, job.ID)
	if err != nil {
		return fmt.Errorf("list collected measurements for job %s: %w", job.ID, err)
	}
	historyByKey := make(map[measurementKey]models.CollectedMeasurement, len(history))
	active := make(map[measurementKey]struct{})
	for _, m := range history {
		key := measurementKey{
			objectTypeID: m.ObjectTypeId,
			definitionID: m.PerformanceMeasurementDefinitionId,
		}
		historyByKey[key] = m
		if m.IsCurrentlyMeasured {
			active[key] = struct{}{}
		}
	}

	var changes []models.CollectedMeasurement
	for key := range desired {
		if _, found := active[key]; found {
			continue
		}
		at := observedAt
		if previous, found := historyByKey[key]; found {
			at = timestampAfter(observedAt, lastTime(previous.TimeDeleted), observedAt)
		}
		changes = append(changes, newMeasurementChange(job.ID, key, true, at))
	}
	for key := range active {
		if _, found := desired[key]; found {
			continue
		}
		at := removalAt
		if previous, found := historyByKey[key]; found {
			at = timestampAfter(removalAt, lastTime(previous.TimeAdded), observedAt)
		}
		changes = append(changes, newMeasurementChange(job.ID, key, false, at))
	}

	slices.SortFunc(changes, func(a, b models.CollectedMeasurement) int {
		if cmp := bytes.Compare(a.ObjectTypeId[:], b.ObjectTypeId[:]); cmp != 0 {
			return cmp
		}
		return bytes.Compare(a.PerformanceMeasurementDefinitionId[:], b.PerformanceMeasurementDefinitionId[:])
	})

	for _, change := range changes {
		if err := r.Repository.SaveCollectedMeasurement(ctx, change); err != nil {
			return fmt.Errorf("save collected measurement for job %s: %w", job.ID, err)
		}
	}
	return nil
}

// timestampAfter returns preferred when it is strictly after floor. Otherwise
// it uses fallback when that is later, or the smallest PostgreSQL timestamp
// increment after floor. This keeps add/remove operations ordered even when a
// stale scan or lifecycle stop time predates an existing period boundary.
func timestampAfter(preferred, floor, fallback time.Time) time.Time {
	if preferred.After(floor) {
		return preferred
	}
	if fallback.After(floor) {
		return fallback
	}
	return floor.Add(time.Microsecond)
}

func lastTime(times *[]time.Time) time.Time {
	if times == nil || len(*times) == 0 {
		return time.Time{}
	}
	return (*times)[len(*times)-1]
}

func (r *Reconciler) desiredPairs(
	ctx context.Context, job models.MeasurementJob,
) (map[measurementKey]struct{}, error) {
	entries, err := r.Catalog.Select(ctx, job.Definition.MeasurementSelectionCriteria)
	if err != nil {
		return nil, fmt.Errorf("select measurements: %w", err)
	}

	pairs := make(map[measurementKey]struct{})
	for _, entry := range entries {
		definitionID := entry.Definition.PerformanceMeasureDefinitionId
		if definitionID == uuid.Nil {
			return nil, fmt.Errorf("catalog returned a nil measurement definition ID")
		}
		targets, err := r.Resolver.Resolve(ctx, job.Definition.ResourceScopeCriteria, entry)
		if err != nil {
			return nil, fmt.Errorf("resolve definition %s: %w", definitionID, err)
		}
		for _, target := range targets {
			typeID := target.Object.ObjectTypeId
			if typeID == uuid.Nil {
				return nil, fmt.Errorf("resolver returned a nil object type ID for definition %s", definitionID)
			}
			pairs[measurementKey{objectTypeID: typeID, definitionID: definitionID}] = struct{}{}
		}
	}
	return pairs, nil
}

func newMeasurementChange(
	jobID uuid.UUID, key measurementKey, active bool, at time.Time,
) models.CollectedMeasurement {
	m := models.CollectedMeasurement{
		JobID: jobID,
		CollectedMeasurement: pm.CollectedMeasurement{
			ObjectTypeId:                       key.objectTypeID,
			PerformanceMeasurementDefinitionId: key.definitionID,
			IsCurrentlyMeasured:                active,
		},
	}
	if active {
		m.TimeAdded = &[]time.Time{at}
	} else {
		m.TimeDeleted = &[]time.Time{at}
	}
	return m
}
