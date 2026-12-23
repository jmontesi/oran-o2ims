/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models

import (
	"maps"
	"reflect"

	"github.com/oapi-codegen/nullable"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

// PerformanceServiceConfiguration holds the settings shared by all performance jobs.
type PerformanceServiceConfiguration struct {
	Version         int64 `db:"version" json:"-"` // Used for the HTTP ETag.
	RetentionPeriod int   `db:"retention_period"` // days
	// Numeric values read from the database use json.Number to preserve precision.
	Extensions Extensions `db:"extensions"`
}

func (PerformanceServiceConfiguration) TableName() string  { return "performance_service_configuration" }
func (PerformanceServiceConfiguration) PrimaryKey() string { return "id" }
func (PerformanceServiceConfiguration) OnConflict() string { return "" }

// Extensions is the lossless JSON object used for configuration in the API and database.
type Extensions = serviceconfig.Extensions

// PerformanceServiceConfigurationPatch holds the fields supplied by a merge-patch request.
// Omitted extensions are preserved, null removes the map, and an object merges its keys.
type PerformanceServiceConfigurationPatch struct {
	RetentionPeriod *int
	Extensions      nullable.Nullable[map[string]any]
}

// ApplyTo updates only the supplied settings. It leaves the original
// extensions object intact so callers can compare it with the merged result.
func (patch PerformanceServiceConfigurationPatch) ApplyTo(config *PerformanceServiceConfiguration) {
	if patch.RetentionPeriod != nil {
		config.RetentionPeriod = *patch.RetentionPeriod
	}
	if patch.Extensions.IsSpecified() {
		config.Extensions = svcutils.MergePatchMap(cloneExtensionObjects(config.Extensions), patch.Extensions.GetOrEmpty())
	}
}

// JSON Merge Patch only mutates objects. Arrays and scalar values can be shared.
func cloneExtensionObjects(object map[string]any) map[string]any {
	result := maps.Clone(object)
	for key, value := range result {
		if child, ok := value.(map[string]any); ok {
			result[key] = cloneExtensionObjects(child)
		}
	}
	return result
}

// ConfigurationPatchResult carries the committed configuration and its changes.
// The repository computes the changes against the row locked for the update.
type ConfigurationPatchResult struct {
	Configuration *PerformanceServiceConfiguration
	Changes       PerformanceServiceConfigurationPatch
}

func ConfigurationChanges(before, after *PerformanceServiceConfiguration) PerformanceServiceConfigurationPatch {
	var changes PerformanceServiceConfigurationPatch
	if before.RetentionPeriod != after.RetentionPeriod {
		changes.RetentionPeriod = new(after.RetentionPeriod)
	}
	if !reflect.DeepEqual(before.Extensions, after.Extensions) {
		if after.Extensions == nil {
			changes.Extensions.SetNull()
		} else {
			changes.Extensions.Set(after.Extensions)
		}
	}
	return changes
}

func (patch PerformanceServiceConfigurationPatch) IsEmpty() bool {
	return patch.RetentionPeriod == nil && !patch.Extensions.IsSpecified()
}

// ToResponse returns the resulting values for changed attributes only.
func (result *ConfigurationPatchResult) ToResponse() pm.PerformanceServiceConfigurationPatchResponse {
	var body pm.PerformanceServiceConfigurationPatchResponse
	if days := result.Changes.RetentionPeriod; days != nil {
		body.RetentionPeriod = new(int32(*days)) //nolint:gosec // PostgreSQL INTEGER is int32.
	}
	switch {
	case result.Changes.Extensions.IsNull():
		body.Extensions.SetNull()
	case result.Changes.Extensions.IsSpecified():
		body.Extensions.Set(result.Changes.Extensions.GetOrEmpty())
	}
	return body
}

// ToAPI returns the public configuration, preserving an explicitly empty extensions object.
func (config *PerformanceServiceConfiguration) ToAPI() pm.PerformanceServiceConfiguration {
	body := pm.PerformanceServiceConfiguration{
		RetentionPeriod: int32(config.RetentionPeriod), //nolint:gosec // PostgreSQL INTEGER is int32.
	}
	if config.Extensions != nil {
		body.Extensions = &config.Extensions
	}
	return body
}

// ConfigurationPatchFromAPI preserves absent fields and explicit nulls for the atomic update.
func ConfigurationPatchFromAPI(body pm.PerformanceServiceConfigurationPatch) PerformanceServiceConfigurationPatch {
	var patch PerformanceServiceConfigurationPatch
	if days := body.RetentionPeriod; days != nil {
		patch.RetentionPeriod = new(int(*days))
	}
	switch {
	case body.Extensions.IsNull():
		patch.Extensions.SetNull()
	case body.Extensions.IsSpecified():
		patch.Extensions.Set(body.Extensions.GetOrEmpty())
	}
	return patch
}
