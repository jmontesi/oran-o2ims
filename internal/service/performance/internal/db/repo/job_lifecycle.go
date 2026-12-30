/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/sm"
	"github.com/stephenafamo/bob/dialect/psql/um"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

var (
	// ErrInvalidJobTransition indicates a state/status pair or transition that
	// the lifecycle state machine does not allow.
	ErrInvalidJobTransition = errors.New("invalid measurement job state transition")
	// ErrPreinstalledJob indicates a consumer lifecycle or definition change to
	// a preinstalled job.
	ErrPreinstalledJob = errors.New("preinstalled measurement jobs are read-only")
	// ErrJobDefinitionChanged indicates an attempt to change the definition or
	// preinstalled flag through the lifecycle-only update.
	ErrJobDefinitionChanged = errors.New("measurement job definition cannot be changed through a lifecycle update")
)

type lastActiveAction int

const (
	lastActivePreserve lastActiveAction = iota
	lastActiveSet
	lastActiveClear
)

// UpdateJob applies a lifecycle change and increments the version in one
// transaction. The definition and preinstalled flag are immutable here;
// definition edits belong to PatchJob. The caller's expected versions, when
// supplied, protect against stale writes and late evaluation results.
func (r *PerformanceRepository) UpdateJob(ctx context.Context, job models.MeasurementJob, expectedVersions ...int64) (*models.MeasurementJob, error) {
	var updated *models.MeasurementJob
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getJobForUpdate(ctx, job.ID)
		if err != nil {
			return err
		}
		if len(expectedVersions) > 0 && !containsVersion(expectedVersions, current.Version) {
			return ErrPreconditionFailed
		}
		if current.Preinstalled {
			if !job.Preinstalled || !definitionsEqual(job.Definition, current.Definition) {
				return ErrPreinstalledJob
			}
		} else if job.Preinstalled || !definitionsEqual(job.Definition, current.Definition) {
			return ErrJobDefinitionChanged
		}

		var now time.Time
		if err := tx.QueryRow(ctx, "SELECT CURRENT_TIMESTAMP").Scan(&now); err != nil {
			return fmt.Errorf("read current timestamp: %w", err)
		}
		next, action, err := nextLifecycle(*current, job)
		if err != nil {
			return err
		}
		updated, err = locked.updateJobLifecycle(ctx, next, action, now)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("update measurement job: %w", err)
	}
	return updated, nil
}

func containsVersion(versions []int64, version int64) bool {
	for _, v := range versions {
		if v == version {
			return true
		}
	}
	return false
}

// canonicalizeJobDefinition makes an omitted extensions map and an
// explicitly empty one equivalent.
func canonicalizeJobDefinition(def pm.MeasurementJobRequest) pm.MeasurementJobRequest {
	if def.Extensions != nil && len(*def.Extensions) == 0 {
		def.Extensions = nil
	}
	return def
}

// definitionsEqual compares the immutable definition.
func definitionsEqual(a, b pm.MeasurementJobRequest) bool {
	return reflect.DeepEqual(canonicalizeJobDefinition(a), canonicalizeJobDefinition(b))
}

func (r *PerformanceRepository) getJobForUpdate(ctx context.Context, id uuid.UUID) (*models.MeasurementJob, error) {
	job := models.MeasurementJob{}
	return r.queryJob(ctx, psql.Select(
		sm.Columns(jobColumns()...),
		sm.From(job.TableName()),
		sm.Where(psql.Quote(job.PrimaryKey()).EQ(psql.Arg(id))),
		sm.ForUpdate(),
	))
}

// nextLifecycle validates the requested transition and returns the row to
// persist plus what to do with last_active_at.
func nextLifecycle(current, desired models.MeasurementJob) (models.MeasurementJob, lastActiveAction, error) {
	next := current
	if current.Preinstalled {
		if desired.Preinstalled != current.Preinstalled {
			return next, lastActivePreserve, ErrPreinstalledJob
		}
		if current.State != pm.ACTIVE || desired.State != pm.ACTIVE ||
			!reflect.DeepEqual(current.Suspension, desired.Suspension) {
			return next, lastActivePreserve, ErrPreinstalledJob
		}
		if !isActiveStatus(desired.Status) {
			return next, lastActivePreserve, ErrInvalidJobTransition
		}
		next.Status = desired.Status
		return next, lastActivePreserve, nil
	}
	if current.State == pm.DEPRECATED {
		return next, lastActivePreserve, ErrInvalidJobTransition
	}
	if !validWindow(desired.Suspension) {
		return next, lastActivePreserve, ErrInvalidJobTransition
	}

	next.State = desired.State
	next.Suspension = desired.Suspension
	switch desired.State {
	case pm.ACTIVE:
		switch current.State {
		case pm.ACTIVE:
			if !isActiveStatus(desired.Status) {
				return next, lastActivePreserve, ErrInvalidJobTransition
			}
			next.Status = desired.Status
			return next, lastActiveClear, nil
		case pm.SUSPENDED:
			if desired.Status != pm.RUNNING {
				return next, lastActivePreserve, ErrInvalidJobTransition
			}
			next.Status = pm.RUNNING
			next.Suspension = nil
			return next, lastActiveClear, nil
		}
	case pm.SUSPENDED:
		if desired.Status != pm.IDLE {
			return next, lastActivePreserve, ErrInvalidJobTransition
		}
		next.Status = pm.IDLE
		if current.State == pm.ACTIVE {
			return next, lastActiveSet, nil
		}
		return next, lastActivePreserve, nil
	case pm.DEPRECATED:
		if current.State != pm.SUSPENDED || desired.Status != pm.PENDINGDELETE {
			return next, lastActivePreserve, ErrInvalidJobTransition
		}
		next.Status = pm.PENDINGDELETE
		next.Suspension = nil
		return next, lastActivePreserve, nil
	}
	return next, lastActivePreserve, ErrInvalidJobTransition
}

// dueTransition returns the lifecycle state a stored window requires at now.
// An ACTIVE job whose whole window has passed is left alone: it missed the
// window while the worker was down, and suspending it retroactively would be
// wrong. A SUSPENDED job resumes once its end time arrives.
func dueTransition(job models.MeasurementJob, now time.Time) (models.MeasurementJob, bool) {
	if job.Suspension == nil {
		return job, false
	}
	window := job.Suspension
	switch job.State {
	case pm.ACTIVE:
		if window.StartTime == nil || now.Before(*window.StartTime) {
			return job, false
		}
		if window.EndTime != nil && !now.Before(*window.EndTime) {
			return job, false
		}
		job.State, job.Status = pm.SUSPENDED, pm.IDLE
		return job, true
	case pm.SUSPENDED:
		if window.EndTime == nil || now.Before(*window.EndTime) {
			return job, false
		}
		job.State, job.Status, job.Suspension = pm.ACTIVE, pm.RUNNING, nil
		return job, true
	}
	return job, false
}

// ApplyDueJobTransitions applies stored suspension windows that are due. It
// uses the same transition rules as UpdateJob, so scheduled and immediate
// lifecycle changes cannot drift apart. Rows locked by another replica are
// skipped and picked up on a later pass.
func (r *PerformanceRepository) ApplyDueJobTransitions(ctx context.Context) (int, error) {
	transitioned := 0
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		var now time.Time
		if err := tx.QueryRow(ctx, "SELECT CURRENT_TIMESTAMP").Scan(&now); err != nil {
			return fmt.Errorf("read current timestamp: %w", err)
		}
		job := models.MeasurementJob{}
		query := psql.Select(
			sm.Columns(jobColumns()...),
			sm.From(job.TableName()),
			sm.Where(psql.And(
				psql.Not(psql.Quote("preinstalled")),
				// These raw predicates are constants; no caller input is
				// interpolated into them.
				psql.Raw("suspension IS NOT NULL"),
				psql.Raw("state IN ('ACTIVE', 'SUSPENDED')"),
			)),
			sm.ForUpdate().SkipLocked(),
		)
		sql, args, err := query.Build(ctx)
		if err != nil {
			return fmt.Errorf("build due job query: %w", err)
		}
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("query due jobs: %w", err)
		}
		jobs, err := pgx.CollectRows(rows, readJob)
		if err != nil {
			return fmt.Errorf("read due jobs: %w", err)
		}
		locked := PerformanceRepository{Db: tx}
		for _, current := range jobs {
			if !validWindow(current.Suspension) {
				slog.WarnContext(ctx, "Skipped job with an invalid suspension window",
					slog.String("jobId", current.ID.String()),
					slog.String("state", string(current.State)))
				continue
			}
			desired, due := dueTransition(current, now)
			if !due {
				continue
			}
			next, action, err := nextLifecycle(current, desired)
			if err != nil {
				// A malformed row must not stall every other job.
				slog.DebugContext(ctx, "Skipped job with an invalid lifecycle transition",
					slog.String("jobId", current.ID.String()), slog.Any("error", err))
				continue
			}
			if _, err := locked.updateJobLifecycle(ctx, next, action, now); err != nil {
				return err
			}
			transitioned++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("apply due job transitions: %w", err)
	}
	return transitioned, nil
}

func isActiveStatus(status pm.JobStatus) bool {
	return status == pm.RUNNING || status == pm.DEGRADED || status == pm.FAILED
}

func validWindow(window *pm.MeasurementJobSuspendRequest) bool {
	return window == nil || window.StartTime == nil || window.EndTime == nil ||
		window.EndTime.After(*window.StartTime)
}

// updateJobLifecycle writes only lifecycle columns and increments the version.
func (r *PerformanceRepository) updateJobLifecycle(ctx context.Context, job models.MeasurementJob, action lastActiveAction, now time.Time) (*models.MeasurementJob, error) {
	switch action {
	case lastActiveSet:
		job.LastActiveAt = &now
	case lastActiveClear:
		job.LastActiveAt = nil
	}
	tags := svcutils.GetAllDBTagsFromStruct(models.MeasurementJob{})
	return r.queryJob(ctx, psql.Update(
		um.Table(job.TableName()),
		um.SetCol(tags["State"]).ToArg(job.State),
		um.SetCol(tags["Status"]).ToArg(job.Status),
		um.SetCol(tags["Suspension"]).ToArg(job.Suspension),
		um.SetCol(tags["LastActiveAt"]).ToArg(job.LastActiveAt),
		um.SetCol(tags["Version"]).To(psql.Quote(tags["Version"]).Plus(psql.Arg(1))),
		um.Where(psql.Quote(job.PrimaryKey()).EQ(psql.Arg(job.ID))),
		um.Returning(jobColumns()...),
	))
}
