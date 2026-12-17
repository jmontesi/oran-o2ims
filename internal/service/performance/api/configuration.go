/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

var errInvalidIfMatch = errors.New("If-Match must be * or a list of quoted entity tags")

func configurationETag(version int64) string {
	return `"` + strconv.FormatInt(version, 10) + `"`
}

// expectedVersions returns the strong tags that can match a repository version.
// An asterisk matches the existing singleton. The repository only updates existing rows.
func expectedVersions(header *string) ([]int64, error) {
	if header == nil {
		return nil, nil
	}
	list := strings.Trim(*header, " \t")
	if list == "*" {
		return nil, nil
	}
	var versions []int64
	for list != "" {
		// HTTP list recipients ignore empty members.
		if rest, ok := strings.CutPrefix(list, ","); ok {
			list = strings.TrimLeft(rest, " \t")
			continue
		}
		token, weak := strings.CutPrefix(list, "W/")
		token, quoted := strings.CutPrefix(token, `"`)
		tag, rest, closed := strings.Cut(token, `"`)
		if !quoted || !closed || strings.IndexFunc(tag, func(r rune) bool { return r < 0x21 || r == 0x7f }) >= 0 {
			return nil, errInvalidIfMatch
		}
		if v, err := strconv.ParseInt(tag, 10, 64); !weak && err == nil && v > 0 && strconv.FormatInt(v, 10) == tag {
			versions = append(versions, v)
		}
		list = strings.TrimLeft(rest, " \t")
		if list != "" && list[0] != ',' {
			return nil, errInvalidIfMatch
		}
	}
	if len(versions) == 0 {
		return nil, repo.ErrPreconditionFailed
	}
	return versions, nil
}

func (s *PerformanceServer) GetServiceConfiguration(ctx context.Context, _ pm.GetServiceConfigurationRequestObject) (pm.GetServiceConfigurationResponseObject, error) {
	config, err := s.ConfigurationRepository.GetPerformanceServiceConfiguration(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "Failed to read performance service configuration", slog.Any("error", err))
		return pm.GetServiceConfiguration500ApplicationProblemPlusJSONResponse{
			Error500ApplicationProblemPlusJSONResponse: pm.Error500ApplicationProblemPlusJSONResponse{Status: http.StatusInternalServerError, Detail: "Could not read performance service configuration"},
		}, nil
	}
	tag := configurationETag(config.Version)
	return pm.GetServiceConfiguration200JSONResponse{Body: config.ToAPI(), Headers: pm.GetServiceConfiguration200ResponseHeaders{ETag: &tag}}, nil
}

func (s *PerformanceServer) PutServiceConfiguration(ctx context.Context, req pm.PutServiceConfigurationRequestObject) (pm.PutServiceConfigurationResponseObject, error) {
	versions, err := expectedVersions(req.Params.IfMatch)
	if err != nil {
		return configurationWriteError(ctx, req.Params.IfMatch, err), nil
	}
	config := models.PerformanceServiceConfiguration{RetentionPeriod: int(req.Body.RetentionPeriod)}
	if req.Body.Extensions != nil {
		config.Extensions = *req.Body.Extensions
	}
	saved, err := s.ConfigurationRepository.ReplacePerformanceServiceConfiguration(ctx, config, versions...)
	if err != nil {
		return configurationWriteError(ctx, req.Params.IfMatch, err), nil
	}
	tag := configurationETag(saved.Version)
	return pm.PutServiceConfiguration200JSONResponse{Body: saved.ToAPI(), Headers: pm.PutServiceConfiguration200ResponseHeaders{ETag: &tag}}, nil
}

func (s *PerformanceServer) PatchServiceConfiguration(ctx context.Context, req pm.PatchServiceConfigurationRequestObject) (pm.PatchServiceConfigurationResponseObject, error) {
	versions, err := expectedVersions(req.Params.IfMatch)
	if err != nil {
		return configurationWriteError(ctx, req.Params.IfMatch, err), nil
	}
	patch := models.ConfigurationPatchFromAPI(*req.Body)
	saved, err := s.ConfigurationRepository.PatchPerformanceServiceConfiguration(ctx, patch, versions...)
	if err != nil {
		return configurationWriteError(ctx, req.Params.IfMatch, err), nil
	}
	tag := configurationETag(saved.Version)
	return pm.PatchServiceConfiguration200JSONResponse{Body: saved.ToAPI(), Headers: pm.PatchServiceConfiguration200ResponseHeaders{ETag: &tag}}, nil
}

// Both configuration writes expose the same ProblemDetails for the same failure.
type configurationWriteProblem struct {
	status int
	detail string
}

func configurationWriteError(ctx context.Context, ifMatch *string, err error) configurationWriteProblem {
	switch {
	case errors.Is(err, errInvalidIfMatch):
		return configurationWriteProblem{http.StatusBadRequest, errInvalidIfMatch.Error()}
	case errors.Is(err, repo.ErrInvalidRetentionPeriod):
		return configurationWriteProblem{http.StatusBadRequest, "retentionPeriod must be between 1 and 2147483647 days"}
	case errors.Is(err, repo.ErrPreconditionFailed), ifMatch != nil && errors.Is(err, svcutils.ErrNotFound):
		return configurationWriteProblem{http.StatusPreconditionFailed, "If-Match does not match the current configuration ETag"}
	default:
		slog.ErrorContext(ctx, "Failed to update performance service configuration", slog.Any("error", err))
		return configurationWriteProblem{http.StatusInternalServerError, "Could not update performance service configuration"}
	}
}

func (p configurationWriteProblem) VisitPutServiceConfigurationResponse(w http.ResponseWriter) error {
	return p.write(w)
}

func (p configurationWriteProblem) VisitPatchServiceConfigurationResponse(w http.ResponseWriter) error {
	return p.write(w)
}

func (p configurationWriteProblem) write(w http.ResponseWriter) error {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.status)
	if err := json.NewEncoder(w).Encode(common.ProblemDetails{Status: p.status, Detail: p.detail}); err != nil {
		return fmt.Errorf("write configuration problem: %w", err)
	}
	return nil
}
