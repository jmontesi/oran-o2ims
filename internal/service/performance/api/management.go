/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/management"
)

func failure(ctx context.Context, err error) problem {
	var p management.Problem
	switch {
	case errors.As(err, &p):
		return problem{p.Status, p.Detail}
	case errors.Is(err, utils.ErrNotFound):
		return problem{http.StatusNotFound, "Resource not found"}
	case errors.Is(err, errInvalidIfMatch):
		return problem{http.StatusBadRequest, errInvalidIfMatch.Error()}
	case errors.Is(err, repo.ErrPreconditionFailed):
		return problem{http.StatusPreconditionFailed, "If-Match does not match the current ETag"}
	default:
		slog.ErrorContext(ctx, "Performance management request failed", slog.Any("error", err))
		return problem{http.StatusInternalServerError, "Could not complete performance management request"}
	}
}

func checkVersion(header *string, version int64) error {
	versions, err := expectedVersions(header)
	if err != nil {
		return err
	}
	if len(versions) > 0 && !slices.Contains(versions, version) {
		return repo.ErrPreconditionFailed
	}
	return nil
}

func patchFailure(ctx context.Context, header *string, err error) problem {
	if errors.Is(err, repo.ErrPreconditionFailed) && (header == nil || strings.TrimSpace(*header) == "*") {
		return problem{http.StatusConflict, "Resource changed during the update"}
	}
	return failure(ctx, err)
}

func (p problem) VisitListMeasurementJobsResponse(w http.ResponseWriter) error   { return p.write(w) }
func (p problem) VisitGetMeasurementJobResponse(w http.ResponseWriter) error     { return p.write(w) }
func (p problem) VisitCreateMeasurementJobResponse(w http.ResponseWriter) error  { return p.write(w) }
func (p problem) VisitPatchMeasurementJobResponse(w http.ResponseWriter) error   { return p.write(w) }
func (p problem) VisitDeleteMeasurementJobResponse(w http.ResponseWriter) error  { return p.write(w) }
func (p problem) VisitResumeMeasurementJobResponse(w http.ResponseWriter) error  { return p.write(w) }
func (p problem) VisitSuspendMeasurementJobResponse(w http.ResponseWriter) error { return p.write(w) }
func (p problem) VisitListSubscriptionsResponse(w http.ResponseWriter) error     { return p.write(w) }
func (p problem) VisitCreateSubscriptionResponse(w http.ResponseWriter) error    { return p.write(w) }
func (p problem) VisitGetSubscriptionResponse(w http.ResponseWriter) error       { return p.write(w) }
func (p problem) VisitPatchSubscriptionResponse(w http.ResponseWriter) error     { return p.write(w) }
func (p problem) VisitDeleteSubscriptionResponse(w http.ResponseWriter) error    { return p.write(w) }
