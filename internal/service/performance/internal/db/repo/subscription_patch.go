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

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// ErrInvalidSubscriptionPatch indicates a patch that is not a JSON object or
// contains fields outside the subscription definition.
var ErrInvalidSubscriptionPatch = errors.New("subscription patch contains invalid definition fields")

var (
	subscriptionPatchKeys = map[string]struct{}{
		"callback":                          {},
		"consumerPerformanceSubscriptionId": {},
		"subscriptionCriteria":              {},
		"reportDeliveryMechanism":           {},
		"measurementReportingFrequency":     {},
		"extensions":                        {},
	}
	subscriptionCriteriaKeys = map[string]struct{}{
		"jobCriteria":          {},
		"resourceTypeCriteria": {},
		"resourceCriteria":     {},
		"measurementCriteria":  {},
	}
	reportingFrequencyKeys = map[string]struct{}{
		"subscriptionMode":  {},
		"reportInterval":    {},
		"suppressRedundant": {},
		"heartbeatInterval": {},
	}
)

// PatchSubscription applies a JSON merge patch to the definition. Omitted
// fields are preserved, null removes optional keys, and the delivery cursor
// is never written. A no-op preserves the version.
func (r *PerformanceRepository) PatchSubscription(ctx context.Context, id uuid.UUID, patch json.RawMessage, expectedVersions ...int64) (*models.PerformanceSubscription, error) {
	patchMap, err := decodePatchObject(patch, ErrInvalidSubscriptionPatch)
	if err != nil {
		return nil, err
	}
	if err := validateSubscriptionPatchKeys(patchMap); err != nil {
		return nil, err
	}

	var updated *models.PerformanceSubscription
	err = pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getSubscriptionForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if len(expectedVersions) > 0 && !containsVersion(expectedVersions, current.Version) {
			return ErrPreconditionFailed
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
			return fmt.Errorf("encode patched subscription: %w", err)
		}
		next, err := decodeSubscriptionDefinition(encoded)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrInvalidSubscriptionPatch, err)
		}
		if err := validateSubscriptionDefinition(next); err != nil {
			return err
		}
		updated, err = locked.updateSubscriptionDefinition(ctx, id, next)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("patch subscription: %w", err)
	}
	return updated, nil
}

func validateSubscriptionPatchKeys(patch map[string]any) error {
	for key, value := range patch {
		if _, ok := subscriptionPatchKeys[key]; !ok {
			return fmt.Errorf("%w: %s", ErrInvalidSubscriptionPatch, key)
		}
		switch key {
		case "subscriptionCriteria":
			if err := validateNestedPatchKeys(value, subscriptionCriteriaKeys, key); err != nil {
				return err
			}
		case "measurementReportingFrequency":
			if err := validateNestedPatchKeys(value, reportingFrequencyKeys, key); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateNestedPatchKeys(value any, allowed map[string]struct{}, path string) error {
	if value == nil {
		return nil
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil // the merged decode reports the type error
	}
	for key := range object {
		if _, ok := allowed[key]; !ok {
			return fmt.Errorf("%w: %s.%s", ErrInvalidSubscriptionPatch, path, key)
		}
	}
	return nil
}

// decodeSubscriptionDefinition decodes a complete definition, rejecting fields
// that are not part of the public request.
func decodeSubscriptionDefinition(data []byte) (pm.PerformanceSubscriptionData, error) {
	var def pm.PerformanceSubscriptionData
	if err := decodeJSON(data, &def, true); err != nil {
		return def, fmt.Errorf("decode subscription definition: %w", err)
	}
	return def, nil
}
