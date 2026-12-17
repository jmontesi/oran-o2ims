/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"cmp"
	"slices"
)

// DictionaryEntry is one performance measure definition as it appears in the dictionary.
type DictionaryEntry struct {
	DefinitionID    string   `json:"performanceMeasureDefinitionId"`
	Name            string   `json:"measurementName"`
	Class           string   `json:"measureObjectClass"`
	MeasurementType string   `json:"measurementType,omitempty"`
	Unit            string   `json:"measurementUnit,omitempty"`
	Description     string   `json:"description,omitempty"`
	Dimensions      []string `json:"measurementDimensionLabels,omitempty"`
	DimensionPolicy string   `json:"measurementDimensionPolicy,omitempty"`
	// MeasureSet is the definition's role in the measure set, such as
	// SOURCE_MEASUREMENT or CONTEXT_INDICATOR; empty when undeclared.
	MeasureSet  string `json:"measureSet,omitempty"`
	MappingName string `json:"mappingName,omitempty"`
}

// Class groups the dictionary entries of one measure object class.
type Class struct {
	Class   string            `json:"measureObjectClass"`
	Entries []DictionaryEntry `json:"entries"`
}

// Dictionary is the deterministic projection of a catalog. Classes are sorted
// by class name and entries by definition ID. Unmapped lists the definitions
// that have no runnable mapping, so they are visible instead of silently
// dropped.
type Dictionary struct {
	Classes  []Class           `json:"classes"`
	Unmapped []DictionaryEntry `json:"unmappedDefinitions,omitempty"`
}

// Build projects c into a dictionary. It never fails: a definition without a
// mapping is reported in Unmapped.
func Build(c *Store) *Dictionary {
	d := &Dictionary{}
	entries := make(map[string][]DictionaryEntry)
	for id, def := range c.Definitions {
		e := DictionaryEntry{
			DefinitionID:    id,
			Name:            def.Name,
			Class:           def.Class,
			MeasurementType: def.CollectionMethodOrEmpty(),
			Unit:            def.UnitOrEmpty(),
			Description:     def.Description,
		}
		m, ok := c.ByID(id)
		if !ok {
			d.Unmapped = append(d.Unmapped, e)
			continue
		}
		e.MappingName = m.Name
		e.Dimensions = slices.Clone(m.DimensionLabels)
		if m.DimensionPolicy != nil {
			e.DimensionPolicy = m.DimensionPolicy.Mode
		}
		e.MeasureSet = m.MeasurementRole
		entries[e.Class] = append(entries[e.Class], e)
	}

	for class, list := range entries {
		slices.SortFunc(list, func(a, b DictionaryEntry) int {
			return cmp.Compare(a.DefinitionID, b.DefinitionID)
		})
		d.Classes = append(d.Classes, Class{Class: class, Entries: list})
	}
	slices.SortFunc(d.Classes, func(a, b Class) int {
		return cmp.Compare(a.Class, b.Class)
	})
	slices.SortFunc(d.Unmapped, func(a, b DictionaryEntry) int {
		return cmp.Compare(a.DefinitionID, b.DefinitionID)
	})
	return d
}
