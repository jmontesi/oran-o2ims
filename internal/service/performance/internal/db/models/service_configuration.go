/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/oapi-codegen/nullable"
)

// PerformanceServiceConfiguration holds the settings shared by all performance jobs.
type PerformanceServiceConfiguration struct {
	Version         int64      `db:"version" json:"-"` // Used for the HTTP ETag.
	RetentionPeriod int        `db:"retention_period"` // days
	Extensions      Extensions `db:"extensions"`
}

func (PerformanceServiceConfiguration) TableName() string  { return "performance_service_configuration" }
func (PerformanceServiceConfiguration) PrimaryKey() string { return "id" }
func (PerformanceServiceConfiguration) OnConflict() string { return "" }

// Extensions preserves JSON numbers when reading settings for a later merge patch.
type Extensions map[string]any

func (e *Extensions) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode((*map[string]any)(e)); err != nil {
		return fmt.Errorf("decode performance configuration extensions: %w", err)
	}
	return nil
}

// PerformanceServiceConfigurationPatch holds the fields supplied by a merge-patch request.
// Omitted extensions are preserved, null removes the map, and an object merges its keys.
type PerformanceServiceConfigurationPatch struct {
	RetentionPeriod *int
	Extensions      nullable.Nullable[map[string]any]
}

// ApplyTo updates only the supplied settings.
func (patch PerformanceServiceConfigurationPatch) ApplyTo(config *PerformanceServiceConfiguration) {
	if patch.RetentionPeriod != nil {
		config.RetentionPeriod = *patch.RetentionPeriod
	}
	if patch.Extensions.IsSpecified() {
		config.Extensions = mergeExtensions(config.Extensions, patch.Extensions.GetOrEmpty())
	}
}

func mergeExtensions(current, patch map[string]any) map[string]any {
	if patch == nil {
		return nil
	}
	if current == nil {
		current = make(map[string]any)
	}
	for key, value := range patch {
		switch value := value.(type) {
		case nil:
			delete(current, key)
		case map[string]any:
			child, _ := current[key].(map[string]any)
			current[key] = mergeExtensions(child, value)
		default:
			current[key] = value
		}
	}
	return current
}
