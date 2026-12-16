/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package evaluator runs one evaluation tick of the performance service:
// resolve a job's scope, render each definition's PromQL, query Thanos,
// validate the samples, and project them into O-RAN measurement records. It
// also derives the job status the reporter persists.
package evaluator

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

// ClusterIDLabel is ACM's forwarding label carrying the managed cluster ID. It
// is a cross-check, never part of the identity or a dimension.
const ClusterIDLabel = resolver.ClusterIDLabel

// ForwardingLabels are collector/provenance labels that never become dimensions.
var ForwardingLabels = []string{"__name__", "cluster", ClusterIDLabel, "tenant_id", "receive"} //nolint:gochecknoglobals // constant

// DefaultSampleSkewTolerance is how far apart two inputs' latest samples may
// be before a multi-input mapping is flagged.
const DefaultSampleSkewTolerance = 5 * time.Minute

// ErrAmbiguousSeries means two series share an identity and dimensions but
// report different values, so no single record can be chosen.
var ErrAmbiguousSeries = errors.New("multiple series per identity and dimensions")

// Series is one validated observation.
type Series struct {
	Identity   map[string]string
	Dimensions map[string]string
	Value      float64
	Timestamp  time.Time
	// Suspect is set when the value is outside the plausible range for its unit.
	Suspect bool
	// ClusterID is the series' forwarding label, or "" when no copy carried one.
	ClusterID string
	// ReportedUnit is the unit the value is known to be in.
	ReportedUnit string
	// SourceSampleTime is when the source last sampled the series, when recovered.
	SourceSampleTime *time.Time
}

// Convention says how percent and ratio values are reported.
type Convention string

// Value conventions.
const (
	ConventionKeep           Convention = ""
	ConventionPercentToRatio Convention = "percent-to-ratio"
	ConventionRatioToPercent Convention = "ratio-to-percent"
)

// Options controls normalization.
type Options struct {
	// Convention converts percent or ratio values to one convention.
	Convention Convention
	// SampleSkewTolerance is how far apart the latest samples of a multi-input
	// mapping's sources may be. Zero means DefaultSampleSkewTolerance.
	SampleSkewTolerance time.Duration
}

// SkewTolerance returns SampleSkewTolerance, or the default when unset.
func (o Options) SkewTolerance() time.Duration {
	if o.SampleSkewTolerance <= 0 {
		return DefaultSampleSkewTolerance
	}
	return o.SampleSkewTolerance
}

const (
	unitRatio   = "ratio"
	unitPercent = "percent"
)

type bounds struct{ lo, hi float64 }

var unitRanges = map[string]bounds{ //nolint:gochecknoglobals // constant
	unitRatio:   {0, 1.0001},
	unitPercent: {0, 100.0001},
	"boolean":   {0, 1},
	"celsius":   {-20, 130},
}

var nonNegativeUnits = []string{ //nolint:gochecknoglobals // constant
	"bytes", "cores", "count", "seconds", "bytes/s", "packets/s", "faults/s",
	"requests/s", "segments/s", "seconds/s", "microseconds", "milliseconds",
}

// Normalize validates samples for mapping m with measurement unit unit.
func Normalize(m *pmdictionary.Recipe, unit string, samples []thanos.Sample, opts Options) ([]Series, []Diagnostic, error) {
	var diags []Diagnostic
	groups := map[string][]Series{}
	var order []string
	for _, s := range samples {
		if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
			diags = append(diags, Diagnostic{Code: DiagNonFinite, Message: labelString(s.Labels)})
			continue
		}
		id, missing := identity(m, s.Labels)
		if len(missing) > 0 {
			diags = append(diags, Diagnostic{Code: DiagMissingID, Message: fmt.Sprintf("missing %s on %s", strings.Join(missing, ","), labelString(s.Labels))})
			continue
		}
		ser := Series{
			Identity:   id,
			Dimensions: dimensions(m, s.Labels),
			Value:      s.Value,
			Timestamp:  s.Timestamp,
			ClusterID:  s.Labels[ClusterIDLabel],
		}
		k := labelString(id) + labelString(ser.Dimensions)
		if _, seen := groups[k]; !seen {
			order = append(order, k)
		}
		groups[k] = append(groups[k], ser)
	}

	out := make([]Series, 0, len(order))
	for _, k := range order {
		g := groups[k]
		if len(g) > 1 {
			for _, s := range g[1:] {
				if s.Value != g[0].Value {
					return nil, diags, fmt.Errorf("%w: %d series for %s", ErrAmbiguousSeries, len(g), k)
				}
			}
			diags = append(diags, Diagnostic{Code: DiagDeduplicated, Message: fmt.Sprintf("%d equal series for %s", len(g), k)})
		}
		latest := slices.MaxFunc(g, func(a, b Series) int { return a.Timestamp.Compare(b.Timestamp) })
		if latest.ClusterID == "" {
			// A copy forwarded without the label must not hide one that has it.
			if i := slices.IndexFunc(g, func(s Series) bool { return s.ClusterID != "" }); i >= 0 {
				latest.ClusterID = g[i].ClusterID
			}
		}
		out = append(out, latest)
	}

	out, unit, convDiags := applyConvention(unit, out, opts.Convention)
	diags = append(diags, convDiags...)
	diags = append(diags, checkRange(unit, out)...)
	return out, diags, nil
}

// applyConvention rewrites percent or ratio values into the requested
// convention and returns the unit they are now expressed in.
func applyConvention(unit string, series []Series, conv Convention) ([]Series, string, []Diagnostic) {
	if len(series) == 0 || conv == ConventionKeep {
		return series, unit, nil
	}
	switch {
	case conv == ConventionPercentToRatio && unit == unitPercent:
		// A percent series whose values are all at most 1 is already a ratio;
		// dividing it again would be wrong.
		if maxV := maxValue(series); maxV <= 1 {
			for i := range series {
				series[i].ReportedUnit = unitRatio
			}
			return series, unitRatio, []Diagnostic{{Code: DiagPercentAsRatio, Message: fmt.Sprintf("all values <= 1 (max %g); reported as ratio", maxV)}}
		}
		for i := range series {
			series[i].Value /= 100
			series[i].ReportedUnit = unitRatio
		}
		return series, unitRatio, []Diagnostic{{Code: DiagUnitConverted, Message: "percent converted to ratio"}}
	case conv == ConventionRatioToPercent && unit == unitRatio:
		for i := range series {
			series[i].Value *= 100
			series[i].ReportedUnit = unitPercent
		}
		return series, unitPercent, []Diagnostic{{Code: DiagUnitConverted, Message: "ratio converted to percent"}}
	}
	return series, unit, nil
}

func checkRange(unit string, series []Series) []Diagnostic {
	b, ok := unitRanges[unit]
	if !ok && slices.Contains(nonNegativeUnits, unit) {
		b, ok = bounds{0, math.Inf(1)}, true
	}
	if !ok || len(series) == 0 {
		return nil
	}
	var diags []Diagnostic
	maxV := maxValue(series)
	for i := range series {
		if v := series[i].Value; v < b.lo || v > b.hi {
			series[i].Suspect = true
			diags = append(diags, Diagnostic{Code: DiagOutOfRange, Message: fmt.Sprintf("%g outside %s range for %s", v, unit, labelString(series[i].Identity))})
		}
	}
	if unit == unitPercent && maxV > 0 && maxV <= 1 {
		diags = append(diags, Diagnostic{Code: DiagPercentAsRatio, Message: fmt.Sprintf("all values <= 1 (max %g) for a percent unit", maxV)})
	}
	return diags
}

func maxValue(series []Series) float64 {
	maxV := math.Inf(-1)
	for _, s := range series {
		maxV = max(maxV, s.Value)
	}
	return maxV
}

func identity(m *pmdictionary.Recipe, labels map[string]string) (map[string]string, []string) {
	required := slices.Clone(m.IdentityLabels)
	// Hardware series identify a server by node_name, but physical-server
	// measures derived from node-exporter already carry a node label.
	if m.Class == pmdictionary.ClassResource && m.NodeLabel() == "" &&
		!slices.Contains(required, pmdictionary.PhysicalServerIdentityLabel) {
		required = append(required, pmdictionary.PhysicalServerIdentityLabel)
	}
	id := make(map[string]string, len(required))
	var missing []string
	for _, l := range required {
		v, ok := labels[l]
		if !ok || v == "" {
			missing = append(missing, l)
			continue
		}
		id[l] = v
	}
	return id, missing
}

// dimensions applies the mapping's dimension policy. Under
// PRESERVE_ALL_REMAINING_LABELS every label that is not identity, node_name,
// forwarding/provenance, or a fixed matcher is a dimension; otherwise only the
// declared dimension labels are. The catalog's prose keep-list is approximated
// by this deny-list for the MVP.
func dimensions(m *pmdictionary.Recipe, labels map[string]string) map[string]string {
	dims := map[string]string{}
	if m.DimensionPolicy != nil && m.DimensionPolicy.Mode == pmdictionary.DimensionModePreserveAll {
		for k, v := range labels {
			if slices.Contains(m.IdentityLabels, k) || k == pmdictionary.PhysicalServerIdentityLabel ||
				slices.Contains(ForwardingLabels, k) {
				continue
			}
			if _, fixed := m.FixedMatchers[k]; fixed {
				continue
			}
			dims[k] = v
		}
		return dims
	}
	// A keep-list never re-exposes identity or forwarding labels, matching
	// thanos.MeasurementDimensions.
	for _, l := range m.DimensionLabels {
		if slices.Contains(m.IdentityLabels, l) || slices.Contains(ForwardingLabels, l) {
			continue
		}
		if v, ok := labels[l]; ok {
			dims[l] = v
		}
	}
	return dims
}

func labelString(l map[string]string) string {
	keys := make([]string, 0, len(l))
	for k := range l {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%q", k, l[k])
	}
	return "{" + strings.Join(parts, ",") + "}"
}
