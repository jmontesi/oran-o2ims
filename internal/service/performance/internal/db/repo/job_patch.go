/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"reflect"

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
	patchKeys = map[string]struct{}{
		"consumerPerformanceJobId":     {},
		"collectionInterval":           {},
		"resourceScopeCriteria":        {},
		"measurementSelectionCriteria": {},
		"extensions":                   {},
	}
	scopeKeys = map[string]struct{}{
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
	patchMap, err := decodePatchObject(patch)
	if err != nil {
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

		currentMap, err := definitionMap(current.Definition)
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

// decodePatchObject decodes a JSON merge patch object. Null, arrays and
// trailing values are rejected.
func decodePatchObject(raw json.RawMessage) (map[string]any, error) {
	var patch map[string]any
	if err := decodeJSON(raw, &patch, false); err != nil || patch == nil {
		return nil, ErrInvalidJobPatch
	}
	if err := validatePatchKeys(patch); err != nil {
		return nil, err
	}
	return patch, nil
}

// validatePatchKeys rejects unknown and lifecycle fields before the merge.
// JSON field names are case-sensitive here even though Go's decoder accepts
// case-insensitive matches, and a null value does not make a forbidden key
// acceptable.
func validatePatchKeys(patch map[string]any) error {
	for key, value := range patch {
		if _, ok := patchKeys[key]; !ok {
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
			if _, ok := scopeKeys[scopeKey]; !ok {
				return fmt.Errorf("%w: resourceScopeCriteria.%s", ErrInvalidJobPatch, scopeKey)
			}
		}
	}
	return nil
}

// jsonEqual compares JSON values semantically. Numbers compare by value, so
// 1e3 and 1000 are equal, while object keys remain presence-sensitive.
func jsonEqual(a, b any) bool {
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for key, value := range av {
			other, ok := bv[key]
			if !ok || !jsonEqual(value, other) {
				return false
			}
		}
		return true
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case json.Number:
		bv, ok := b.(json.Number)
		return ok && jsonNumbersEqual(av, bv)
	default:
		return reflect.DeepEqual(a, b)
	}
}

func jsonNumbersEqual(a, b json.Number) bool {
	ra, okA := new(big.Rat).SetString(a.String())
	rb, okB := new(big.Rat).SetString(b.String())
	if !okA || !okB {
		return a.String() == b.String()
	}
	return ra.Cmp(rb) == 0
}

// cloneJSONObject copies the maps that MergePatchMap mutates. Arrays are
// replaced rather than mutated, so a shallow copy is enough for them.
func cloneJSONObject(object map[string]any) map[string]any {
	clone := make(map[string]any, len(object))
	for key, value := range object {
		switch value := value.(type) {
		case map[string]any:
			clone[key] = cloneJSONObject(value)
		case []any:
			clone[key] = append([]any(nil), value...)
		default:
			clone[key] = value
		}
	}
	return clone
}

// definitionMap converts a stored definition into a JSON object with numbers
// preserved, ready for a merge patch.
func definitionMap(def pm.MeasurementJobRequest) (map[string]any, error) {
	data, err := json.Marshal(def)
	if err != nil {
		return nil, fmt.Errorf("encode job definition: %w", err)
	}
	var object map[string]any
	if err := decodeJSON(data, &object, false); err != nil {
		return nil, fmt.Errorf("decode job definition: %w", err)
	}
	return object, nil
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

func decodeJSON(data []byte, target any, disallowUnknown bool) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if disallowUnknown {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode JSON: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON")
	}
	return nil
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
