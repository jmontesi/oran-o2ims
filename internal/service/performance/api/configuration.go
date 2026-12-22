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
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

var (
	errInvalidIfMatch     = errors.New("If-Match must be * or a list of quoted entity tags")
	errInvalidIfNoneMatch = errors.New("If-None-Match must be * or a list of quoted entity tags")
)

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
	versions, valid := parseVersionTags(list, false)
	if !valid {
		return nil, errInvalidIfMatch
	}
	if len(versions) == 0 {
		return nil, repo.ErrPreconditionFailed
	}
	return versions, nil
}

// parseVersionTags ignores opaque tags that cannot match a configuration version.
// If-None-Match uses weak comparison, so W/ tags count there as well.
func parseVersionTags(list string, weakMatch bool) ([]int64, bool) {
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
			return nil, false
		}
		if v, err := strconv.ParseInt(tag, 10, 64); (!weak || weakMatch) && err == nil && v > 0 && strconv.FormatInt(v, 10) == tag {
			versions = append(versions, v)
		}
		list = strings.TrimLeft(rest, " \t")
		if list != "" && list[0] != ',' {
			return nil, false
		}
	}
	return versions, true
}

func configurationConditions(ifMatch, ifNoneMatch *string) (repo.ConfigurationPreconditions, error) {
	versions, err := expectedVersions(ifMatch)
	if err != nil {
		return repo.ConfigurationPreconditions{}, err
	}
	conditions := repo.ConfigurationPreconditions{
		MatchVersions: versions,
		MatchAny:      ifMatch != nil && strings.Trim(*ifMatch, " \t") == "*",
	}
	if ifNoneMatch == nil {
		return conditions, nil
	}
	list := strings.Trim(*ifNoneMatch, " \t")
	if list == "*" {
		conditions.NonMatchAny = true
		return conditions, nil
	}
	versions, valid := parseVersionTags(list, true)
	if !valid {
		return repo.ConfigurationPreconditions{}, errInvalidIfNoneMatch
	}
	conditions.NonMatchVersions = versions
	return conditions, nil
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
	conditions, err := configurationConditions(req.Params.IfMatch, req.Params.IfNoneMatch)
	if err != nil {
		return configurationWriteError(ctx, err), nil
	}
	config := models.PerformanceServiceConfiguration{RetentionPeriod: int(req.Body.RetentionPeriod)}
	if req.Body.Extensions != nil {
		config.Extensions = *req.Body.Extensions
	}
	saved, err := s.ConfigurationRepository.ReplacePerformanceServiceConfiguration(ctx, config, conditions)
	if err != nil {
		return configurationWriteError(ctx, err), nil
	}
	tag := configurationETag(saved.Version)
	return pm.PutServiceConfiguration200JSONResponse{Body: saved.ToAPI(), Headers: pm.PutServiceConfiguration200ResponseHeaders{ETag: &tag}}, nil
}

func (s *PerformanceServer) PatchServiceConfiguration(ctx context.Context, req pm.PatchServiceConfigurationRequestObject) (pm.PatchServiceConfigurationResponseObject, error) {
	conditions, err := configurationConditions(req.Params.IfMatch, req.Params.IfNoneMatch)
	if err != nil {
		return configurationWriteError(ctx, err), nil
	}
	patch := models.ConfigurationPatchFromAPI(*req.Body)
	saved, err := s.ConfigurationRepository.PatchPerformanceServiceConfiguration(ctx, patch, conditions)
	if err != nil {
		return configurationWriteError(ctx, err), nil
	}
	tag := configurationETag(saved.Configuration.Version)
	return pm.PatchServiceConfiguration200JSONResponse{Body: saved.ToResponse(), Headers: pm.PatchServiceConfiguration200ResponseHeaders{ETag: &tag}}, nil
}

// Both configuration writes expose the same ProblemDetails for the same failure.
type configurationWriteProblem struct {
	status int
	detail string
}

func configurationWriteError(ctx context.Context, err error) configurationWriteProblem {
	switch {
	case errors.Is(err, errInvalidIfMatch), errors.Is(err, errInvalidIfNoneMatch):
		return configurationWriteProblem{http.StatusBadRequest, err.Error()}
	case errors.Is(err, repo.ErrInvalidRetentionPeriod):
		return configurationWriteProblem{http.StatusBadRequest, "retentionPeriod must be between 1 and 2147483647 days"}
	case errors.Is(err, repo.ErrPreconditionFailed):
		return configurationWriteProblem{http.StatusPreconditionFailed, "An ETag precondition failed for the current configuration"}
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
