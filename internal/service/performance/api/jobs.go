/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/management"
)

func (s *PerformanceServer) ListMeasurementJobs(ctx context.Context, req pm.ListMeasurementJobsRequestObject) (pm.ListMeasurementJobsResponseObject, error) {
	p := req.Params
	q, err := management.Select(s.schemas["MeasurementJob"].Value, constants.MeasurementJobsPath, p.AllFields, p.Fields, p.ExcludeFields, p.ExcludeDefault, p.Filter, p.NextpageOpaqueMarker)
	if err != nil {
		return failure(ctx, err), nil
	}
	items, link, err := s.Jobs(ctx, q)
	if err != nil {
		return failure(ctx, err), nil
	}
	return pm.ListMeasurementJobs200JSONResponse{Body: items, Headers: pm.ListMeasurementJobs200ResponseHeaders{Link: link}}, nil
}

func (s *PerformanceServer) GetMeasurementJob(ctx context.Context, req pm.GetMeasurementJobRequestObject) (pm.GetMeasurementJobResponseObject, error) {
	p := req.Params
	q, err := management.Select(s.schemas["MeasurementJob"].Value, constants.MeasurementJobsPath, p.AllFields, p.Fields, p.ExcludeFields, p.ExcludeDefault, nil, nil)
	if err != nil {
		return failure(ctx, err), nil
	}
	job, err := s.Job(ctx, req.MeasurementJobId)
	if err != nil {
		return failure(ctx, err), nil
	}
	out, err := s.Metadata(ctx, *job, q)
	if err != nil {
		return failure(ctx, err), nil
	}
	body, err := management.Project(q, out)
	if err != nil {
		return failure(ctx, err), nil
	}
	var headers pm.GetMeasurementJob200ResponseHeaders
	if job.Version > 0 {
		headers.ETag = new(versionTag(job.Version))
	}
	return pm.GetMeasurementJob200JSONResponse{Body: body, Headers: headers}, nil
}

func (s *PerformanceServer) CreateMeasurementJob(ctx context.Context, req pm.CreateMeasurementJobRequestObject) (pm.CreateMeasurementJobResponseObject, error) {
	if err := s.ValidateJob(ctx, *req.Body); err != nil {
		return failure(ctx, err), nil
	}
	if s.Repository == nil {
		return failure(ctx, management.ErrUnavailable), nil
	}
	job, err := s.Repository.CreateJob(ctx, models.MeasurementJob{ID: uuid.New(), Definition: *req.Body, State: pm.ACTIVE, Status: pm.RUNNING})
	if err != nil {
		return failure(ctx, err), nil
	}
	return pm.CreateMeasurementJob201JSONResponse{Body: management.JobInfo(*job), Headers: pm.CreateMeasurementJob201ResponseHeaders{
		ETag: new(versionTag(job.Version)), Location: new(constants.O2IMSPerformanceBaseURL + constants.MeasurementJobsPath + "/" + job.ID.String()),
	}}, nil
}

func (s *PerformanceServer) PatchMeasurementJob(ctx context.Context, req pm.PatchMeasurementJobRequestObject) (pm.PatchMeasurementJobResponseObject, error) {
	current, err := s.MutableJob(ctx, req.MeasurementJobId)
	if err != nil {
		return failure(ctx, err), nil
	}
	if err := checkVersion(req.Params.IfMatch, current.Version); err != nil {
		return failure(ctx, err), nil
	}
	if err := s.ValidateJobPatch(ctx, current.Definition, *req.Body, s.schemas["MeasurementJobRequest"].Value); err != nil {
		return failure(ctx, err), nil
	}
	saved, err := s.Repository.PatchJob(ctx, current.ID, *req.Body, current.Version)
	if err != nil {
		return patchFailure(ctx, req.Params.IfMatch, err), nil
	}
	return pm.PatchMeasurementJob200JSONResponse{Body: management.JobInfo(*saved), Headers: pm.PatchMeasurementJob200ResponseHeaders{ETag: new(versionTag(saved.Version))}}, nil
}

func (s *PerformanceServer) SuspendMeasurementJob(ctx context.Context, req pm.SuspendMeasurementJobRequestObject) (pm.SuspendMeasurementJobResponseObject, error) {
	if err := s.Transition(ctx, req.MeasurementJobId, management.Suspend, req.Body, time.Now()); err != nil {
		return failure(ctx, err), nil
	}
	return pm.SuspendMeasurementJob202Response{}, nil
}

func (s *PerformanceServer) ResumeMeasurementJob(ctx context.Context, req pm.ResumeMeasurementJobRequestObject) (pm.ResumeMeasurementJobResponseObject, error) {
	if err := s.Transition(ctx, req.MeasurementJobId, management.Resume, nil, time.Now()); err != nil {
		return failure(ctx, err), nil
	}
	return pm.ResumeMeasurementJob202Response{}, nil
}

func (s *PerformanceServer) DeleteMeasurementJob(ctx context.Context, req pm.DeleteMeasurementJobRequestObject) (pm.DeleteMeasurementJobResponseObject, error) {
	if err := s.Transition(ctx, req.MeasurementJobId, management.Deprecate, nil, time.Now()); err != nil {
		return failure(ctx, err), nil
	}
	return pm.DeleteMeasurementJob204Response{}, nil
}
