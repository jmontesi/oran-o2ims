/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package management

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// TierZero expands catalog templates to the owning inventory types (§9.6).
// Derive each job's identity from the class template and immutable type ID.
func (s Service) TierZero(ctx context.Context) ([]models.MeasurementJob, error) {
	templates, err := s.Catalog.TierZeroJobs(ctx)
	if err != nil {
		return nil, fmt.Errorf("list preinstalled jobs: %w", err)
	}
	if s.Types == nil || len(templates) == 0 {
		return templates, nil
	}
	types, err := s.Types.ObjectTypes(ctx)
	if err != nil {
		return nil, fmt.Errorf("list inventory types: %w", err)
	}
	var jobs []models.MeasurementJob
	for _, template := range templates {
		for _, typ := range types {
			if template.Definition.MeasurementSelectionCriteria[pmdictionary.SelectObjectClass] != typ.Class {
				continue
			}
			class := pm.ObjectClass(typ.Class)
			scope := &pm.ResourceScopeCriteria{ObjectClass: &class}
			switch typ.Class {
			case pmdictionary.ClassNodeCluster:
				scope.NodeClusterTypeId = &typ.TypeID
			case pmdictionary.ClassClusterResource:
				scope.ClusterResourceTypeId = &typ.TypeID
			case pmdictionary.ClassResource:
				scope.ResourceTypeId = &typ.TypeID
			default:
				continue
			}
			job := template
			job.ID = uuid.NewSHA1(template.ID, typ.TypeID[:])
			job.Definition.ResourceScopeCriteria = scope
			jobs = append(jobs, job)
		}
	}
	return jobs, nil
}

func (s Service) Job(ctx context.Context, id uuid.UUID) (*models.MeasurementJob, error) {
	if s.Repository != nil {
		job, err := s.Repository.GetJob(ctx, id)
		if err == nil {
			return job, nil
		}
		if !errors.Is(err, utils.ErrNotFound) {
			return nil, fmt.Errorf("read measurement job: %w", err)
		}
	}
	jobs, err := s.TierZero(ctx)
	if err != nil {
		return nil, err
	}
	for i := range jobs {
		if jobs[i].ID == id {
			return &jobs[i], nil
		}
	}
	return nil, utils.ErrNotFound
}

func (s Service) MutableJob(ctx context.Context, id uuid.UUID) (*models.MeasurementJob, error) {
	job, err := s.Job(ctx, id)
	if err != nil {
		return nil, err
	}
	if job.Preinstalled {
		return nil, Problem{http.StatusForbidden, "Preinstalled jobs are read-only"}
	}
	if job.State == pm.DEPRECATED {
		return nil, Problem{http.StatusConflict, "Job is deprecated"}
	}
	return job, nil
}

type Action string

const (
	Suspend   Action = "suspend"
	Resume    Action = "resume"
	Deprecate Action = "delete"
)

func (s Service) Transition(ctx context.Context, id uuid.UUID, action Action, window *pm.MeasurementJobSuspendRequest, now time.Time) error {
	job, err := s.MutableJob(ctx, id)
	if err != nil {
		return err
	}
	next := *job
	switch action {
	case Suspend:
		if job.State != pm.ACTIVE {
			return Problem{http.StatusConflict, "Only active jobs can be suspended"}
		}
		start := now
		if window != nil {
			if window.StartTime != nil && window.StartTime.After(now) {
				start = *window.StartTime
			}
			if window.EndTime != nil && !window.EndTime.After(start) {
				return invalid("Suspension must end after its effective start")
			}
		}
		next.Suspension = window
		if !start.After(now) {
			next.State, next.Status = pm.SUSPENDED, pm.IDLE
		}
	case Resume, Deprecate:
		if job.State != pm.SUSPENDED {
			return Problem{http.StatusConflict, "Job must be suspended first"}
		}
		next.Suspension = nil
		if action == Resume {
			next.State, next.Status = pm.ACTIVE, pm.RUNNING
		} else {
			next.State, next.Status = pm.DEPRECATED, pm.PENDINGDELETE
		}
	default:
		return invalid("Unknown job action")
	}
	_, err = s.Repository.UpdateJob(ctx, next, job.Version)
	if errors.Is(err, repo.ErrPreconditionFailed) {
		return Problem{http.StatusConflict, "Job changed during transition"}
	}
	if err != nil {
		return fmt.Errorf("transition measurement job: %w", err)
	}
	return nil
}

func JobInfo(job models.MeasurementJob) pm.MeasurementJob {
	d := job.Definition
	return pm.MeasurementJob{PerformanceMeasurementJobId: job.ID, PreinstalledJob: job.Preinstalled, State: job.State, Status: job.Status,
		CollectionInterval: d.CollectionInterval, ConsumerPerformanceJobId: d.ConsumerPerformanceJobId, Extensions: d.Extensions,
		MeasurementSelectionCriteria: d.MeasurementSelectionCriteria, ResourceScopeCriteria: d.ResourceScopeCriteria}
}

func (s Service) Metadata(ctx context.Context, job models.MeasurementJob, selection Selection) (pm.MeasurementJob, error) {
	out := JobInfo(job)
	if selection.Needs("measuredResources") || selection.Needs("qualifiedResourceTypes") {
		resources, types, err := s.resources(ctx, job.Definition)
		if err != nil {
			return out, err
		}
		out.MeasuredResources = &resources
		out.QualifiedResourceTypes = &types
	}
	if selection.Needs("collectedMeasurements") {
		history := []pm.CollectedMeasurement{}
		if s.Repository != nil {
			rows, err := s.Repository.ListCollectedMeasurements(ctx, job.ID)
			if err != nil {
				return out, fmt.Errorf("read measurement history: %w", err)
			}
			for _, row := range rows {
				history = append(history, row.CollectedMeasurement)
			}
		}
		out.CollectedMeasurements = &history
	}
	return out, nil
}

func (s Service) resources(ctx context.Context, def pm.MeasurementJobRequest) ([]pm.MeasuredResource, []uuid.UUID, error) {
	entries, err := s.Catalog.Select(ctx, def.MeasurementSelectionCriteria)
	if err != nil {
		return nil, nil, fmt.Errorf("select job measures: %w", err)
	}
	type key struct {
		class pm.ObjectClass
		id    uuid.UUID
	}
	seen, types := map[key]bool{}, map[key]bool{}
	objects := []pm.MeasuredResource{}
	for _, entry := range entries {
		targets, err := s.Resolver.Resolve(ctx, def.ResourceScopeCriteria, entry)
		if err != nil {
			return nil, nil, fmt.Errorf("resolve job scope: %w", err)
		}
		for _, target := range targets {
			obj := target.Object
			identity := key{obj.ObjectClass, obj.ObjectId}
			if !seen[identity] {
				objects = append(objects, obj)
				seen[identity] = true
				types[key{obj.ObjectClass, obj.ObjectTypeId}] = true
			}
		}
	}
	slices.SortFunc(objects, func(a, b pm.MeasuredResource) int {
		return cmp.Or(cmp.Compare(a.ObjectClass, b.ObjectClass), strings.Compare(a.ObjectId.String(), b.ObjectId.String()))
	})
	ids := make([]uuid.UUID, 0, len(types))
	for typ := range types {
		ids = append(ids, typ.id)
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
	return objects, ids, nil
}
