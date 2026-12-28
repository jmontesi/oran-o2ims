/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/um"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// ErrInvalidJobPatch indicates that a patch is not a JSON object or contains
// fields that are not part of the writable definition.
var ErrInvalidJobPatch = errors.New("job patch contains invalid definition fields")

var (
	jobPatchKeys = map[string]struct{}{
		"consumerPerformanceJobId":     {},
		"collectionInterval":           {},
		"resourceScopeCriteria":        {},
		"measurementSelectionCriteria": {},
		"extensions":                   {},
	}
	jobScopeKeys = map[string]struct{}{
		"objectClass":           {},
		"resourceId":            {},
		"resourceTypeId":        {},
		"resourcePoolId":        {},
		"nodeClusterId":         {},
		"nodeClusterTypeId":     {},
		"clusterResourceId":     {},
		"clusterResourceTypeId": {},
	}
)

// PatchJob atomically applies a JSON Merge Patch to a consumer-created job's
// definition. Omitted fields are preserved, nested objects merge, null removes
// a key, and arrays replace. Lifecycle columns are never touched. A patch that
// leaves the definition unchanged preserves the version.
func (r *PerformanceRepository) PatchJob(ctx context.Context, id uuid.UUID, patch json.RawMessage, expectedVersions ...int64) (*models.MeasurementJob, error) {
	patchMap, err := decodePatchObject(patch, ErrInvalidJobPatch)
	if err != nil {
		return nil, err
	}
	if err := validateJobPatchKeys(patchMap); err != nil {
		return nil, err
	}

	var updated *models.MeasurementJob
	err = pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getJobForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if len(expectedVersions) > 0 && !containsVersion(expectedVersions, current.Version) {
			return ErrPreconditionFailed
		}
		if current.Preinstalled {
			return ErrPreinstalledJob
		}

		currentMap, err := jsonObject(current.Definition)
		if err != nil {
			return err
		}
		merged := svcutils.MergePatchMap(cloneJSONObject(currentMap), patchMap)
		if jsonEqual(currentMap, merged) {
			updated = current
			return nil
		}
		encoded, err := json.Marshal(merged)
		if err != nil {
			return fmt.Errorf("encode patched definition: %w", err)
		}
		next, err := decodeJobDefinition(encoded)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidJobDefinition, err)
		}
		if err := validateJobDefinition(next); err != nil {
			return err
		}
		updated, err = locked.updateJobDefinition(ctx, id, next)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("patch measurement job: %w", err)
	}
	return updated, nil
}

// validateJobPatchKeys rejects unknown and lifecycle fields before the merge.
// JSON field names are case-sensitive here even though Go's decoder accepts
// case-insensitive matches, and a null value does not make a forbidden key
// acceptable.
func validateJobPatchKeys(patch map[string]any) error {
	for key, value := range patch {
		if _, ok := jobPatchKeys[key]; !ok {
			return fmt.Errorf("%w: %s", ErrInvalidJobPatch, key)
		}
		if key != "resourceScopeCriteria" || value == nil {
			continue
		}
		scope, ok := value.(map[string]any)
		if !ok {
			continue // the merged decode reports the type error
		}
		for scopeKey := range scope {
			if _, ok := jobScopeKeys[scopeKey]; !ok {
				return fmt.Errorf("%w: resourceScopeCriteria.%s", ErrInvalidJobPatch, scopeKey)
			}
		}
	}
	return nil
}

// decodeJobDefinition decodes a complete definition, rejecting fields that are
// not part of the public request.
func decodeJobDefinition(data []byte) (pm.MeasurementJobRequest, error) {
	var def pm.MeasurementJobRequest
	if err := decodeJSON(data, &def, true); err != nil {
		return def, fmt.Errorf("decode definition: %w", err)
	}
	return def, nil
}

func validateJobDefinition(def pm.MeasurementJobRequest) error {
	if def.CollectionInterval < 1 || def.MeasurementSelectionCriteria == nil {
		return ErrInvalidJobDefinition
	}
	return nil
}

// updateJobDefinition writes only the definition and increments the version.
func (r *PerformanceRepository) updateJobDefinition(ctx context.Context, id uuid.UUID, definition pm.MeasurementJobRequest) (*models.MeasurementJob, error) {
	job := models.MeasurementJob{}
	tags := svcutils.GetAllDBTagsFromStruct(models.MeasurementJob{})
	return r.queryJob(ctx, psql.Update(
		um.Table(job.TableName()),
		um.SetCol(tags["Definition"]).ToArg(definition),
		um.SetCol(tags["Version"]).To(psql.Quote(tags["Version"]).Plus(psql.Arg(1))),
		um.Where(psql.Quote(job.PrimaryKey()).EQ(psql.Arg(id))),
		um.Returning(jobColumns()...),
	))
}
