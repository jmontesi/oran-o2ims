/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"slices"
)

// overridesFile is the reviewed change set applied on top of the catalog.
const overridesFile = "data/overrides.json"

// Override changes one mapping. Set at least one action: SumBy, Disable,
// AddIdentityLabels, AddDimensionLabels or RequireSourceScope. SumBy and
// Disable are mutually exclusive.
type Override struct {
	Class   string   `json:"class"`
	Name    string   `json:"name"`
	SumBy   []string `json:"sumBy,omitempty"`
	Disable string   `json:"disable,omitempty"`
	// AddIdentityLabels appends identity labels the draft catalog omitted, so
	// a query is bounded to the object it names and series are attributable.
	AddIdentityLabels []string `json:"addIdentityLabels,omitempty"`
	// AddDimensionLabels appends dimension labels the draft catalog omitted, so
	// sub-resource readings (for example one per drive) do not collide.
	AddDimensionLabels []string `json:"addDimensionLabels,omitempty"`
	// RequireSourceScope declares the channel whose verified runtime matchers
	// the mapping's ${sourceScope} needs before it may run.
	RequireSourceScope string `json:"requireSourceScope,omitempty"`
	Reason             string `json:"reason,omitempty"`
	Evidence           string `json:"evidence"`
}

// Values a RequireSourceScope override writes to the mapping's requirement.
const (
	requireVerifiedRuntimeLabelMatchers = "REQUIRES_VERIFIED_RUNTIME_LABEL_MATCHERS"
	onUnresolvedDoNotExecute            = "Do not execute this query template"
)

// DefaultOverrides returns the embedded overrides.
func DefaultOverrides() ([]Override, error) {
	b, err := fs.ReadFile(embedded, overridesFile)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", overridesFile, err)
	}
	return Parse(b)
}

// Parse decodes and validates an overrides document.
func Parse(b []byte) ([]Override, error) {
	var doc struct {
		Overrides []Override `json:"overrides"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("parse overrides: %w", err)
	}
	for _, o := range doc.Overrides {
		if err := o.validate(); err != nil {
			return nil, err
		}
	}
	return doc.Overrides, nil
}

func (o Override) validate() error {
	id := o.Class + "/" + o.Name
	switch {
	case o.Class == "" || o.Name == "":
		return errors.New("override needs class and name")
	case len(o.SumBy) > 0 && o.Disable != "":
		return fmt.Errorf("override %s: set at most one of sumBy or disable", id)
	case !o.hasAction():
		return fmt.Errorf("override %s: set one of sumBy, disable, addIdentityLabels, addDimensionLabels or requireSourceScope", id)
	case o.Evidence == "":
		return fmt.Errorf("override %s: evidence is required", id)
	case o.Disable == "" && o.Reason == "":
		return fmt.Errorf("override %s: reason is required", id)
	case slices.Contains(o.SumBy, ""):
		return fmt.Errorf("override %s: sumBy label is empty", id)
	case slices.Contains(o.AddIdentityLabels, ""):
		return fmt.Errorf("override %s: addIdentityLabels label is empty", id)
	case slices.Contains(o.AddDimensionLabels, ""):
		return fmt.Errorf("override %s: addDimensionLabels label is empty", id)
	}
	return nil
}

func (o Override) hasAction() bool {
	return len(o.SumBy) > 0 || o.Disable != "" || len(o.AddIdentityLabels) > 0 ||
		len(o.AddDimensionLabels) > 0 || o.RequireSourceScope != ""
}

// Apply changes the catalog in place. It fails if an override names a mapping
// the catalog does not have, so stale overrides are caught when the catalog is
// refreshed.
func Apply(c *Store, overrides []Override) error {
	for _, o := range overrides {
		if err := o.validate(); err != nil {
			return err
		}
		m, ok := c.ByName(o.Class, o.Name)
		if !ok {
			return fmt.Errorf("override %s/%s: no such mapping in catalog", o.Class, o.Name)
		}
		if len(o.SumBy) > 0 {
			for _, l := range o.SumBy {
				if !slices.Contains(m.IdentityLabels, l) {
					return fmt.Errorf("override %s/%s: sumBy label %q is not an identity label", o.Class, o.Name, l)
				}
			}
			m.SumBy = slices.Clone(o.SumBy)
		}
		if o.Disable != "" {
			m.Disabled = o.Disable
		}
		if err := addLabels(&m.IdentityLabels, o.AddIdentityLabels, "identity"); err != nil {
			return fmt.Errorf("override %s/%s: %w", o.Class, o.Name, err)
		}
		if err := addLabels(&m.DimensionLabels, o.AddDimensionLabels, "dimension"); err != nil {
			return fmt.Errorf("override %s/%s: %w", o.Class, o.Name, err)
		}
		if o.RequireSourceScope != "" {
			if m.SourceScopeRequirement != nil {
				return fmt.Errorf("override %s/%s: mapping already declares a sourceScopeRequirement", o.Class, o.Name)
			}
			m.SourceScopeRequirement = &SourceScopeRequirement{
				Channel:      o.RequireSourceScope,
				Status:       requireVerifiedRuntimeLabelMatchers,
				OnUnresolved: onUnresolvedDoNotExecute,
			}
		}
	}
	return nil
}

// addLabels appends labels a mapping does not already declare. Declaring an
// existing label is an error so a stale override fails when the catalog is
// refreshed rather than silently duplicating it.
func addLabels(dst *[]string, add []string, kind string) error {
	for _, l := range add {
		if slices.Contains(*dst, l) {
			return fmt.Errorf("already declares %s label %q", kind, l)
		}
	}
	*dst = append(*dst, add...)
	return nil
}
