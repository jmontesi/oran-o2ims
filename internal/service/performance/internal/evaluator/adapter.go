/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

// DefaultMaxConcurrentQueries bounds the range queries one evaluation runs at once.
const DefaultMaxConcurrentQueries = 4

// ErrInvalidWindow means an evaluation window ends before it starts or has no step.
var ErrInvalidWindow = errors.New("invalid evaluation window")

// RangeEvaluator implements thanos.Evaluator. Each Query names one target the
// ScopeResolver already resolved, so every series it returns belongs to that
// target; there is no inventory lookup per series. Each source binding runs
// one query_range over its part of the window, and each step is validated
// like an instant evaluation.
type RangeEvaluator struct {
	Catalog *pmdictionary.Store
	Querier thanos.RangeQuerier
	// Render sets the forwarding interval and identity aggregation. Its
	// SourceBindings are ignored: each Query brings its own.
	Render   resolver.Options
	Validate Options
	// MaxConcurrent bounds concurrent range queries. Zero means DefaultMaxConcurrentQueries.
	MaxConcurrent int
}

var _ thanos.Evaluator = (*RangeEvaluator)(nil)

// queryOutcome is what one Query contributed, kept per query so results merge
// in request order.
type queryOutcome struct {
	samples []thanos.EvaluatedSample
	missing []thanos.Missing
	codes   []Code
}

// Evaluate implements thanos.Evaluator. Per-query failures become Unavailable
// entries; the error is for an incomplete evaluator, an invalid window or a
// cancelled context.
func (e *RangeEvaluator) Evaluate(ctx context.Context, queries []thanos.Query, w thanos.Window) (thanos.Result, error) {
	switch {
	case e.Catalog == nil:
		return thanos.Result{}, fmt.Errorf("%w: Catalog", ErrIncompleteEngine)
	case e.Querier == nil:
		return thanos.Result{}, fmt.Errorf("%w: Querier", ErrIncompleteEngine)
	}
	if len(queries) == 0 {
		return thanos.Result{Health: thanos.Running}, nil
	}
	step, clamped, err := windowStep(w)
	if err != nil {
		return thanos.Result{}, err
	}

	outcomes := make([]queryOutcome, len(queries))
	var g errgroup.Group
	g.SetLimit(cmp.Or(e.MaxConcurrent, DefaultMaxConcurrentQueries))
	for i, q := range queries {
		g.Go(func() error {
			outcomes[i] = e.evaluateQuery(ctx, q, w, step)
			return nil
		})
	}
	_ = g.Wait() // workers report failures in their outcome
	if err := ctx.Err(); err != nil {
		return thanos.Result{}, fmt.Errorf("evaluate: %w", err)
	}

	var result thanos.Result
	var codes []Code
	for _, o := range outcomes {
		result.Samples = append(result.Samples, o.samples...)
		result.Unavailable = append(result.Unavailable, o.missing...)
		codes = append(codes, o.codes...)
	}
	result.Health = status(len(result.Samples) > 0, codes)
	if clamped && result.Health == thanos.Running {
		result.Health = thanos.Degraded
	}
	return result, nil
}

// windowStep returns the query step: Step, raised to IntervalFloor when ACM's
// floor is coarser, with clamped set so coverage is reported degraded.
func windowStep(w thanos.Window) (step time.Duration, clamped bool, err error) {
	if w.End.Before(w.Start) {
		return 0, false, fmt.Errorf("%w: end %s before start %s", ErrInvalidWindow, w.End, w.Start)
	}
	step = w.Step
	if step < w.IntervalFloor {
		step, clamped = w.IntervalFloor, true
	}
	if step <= 0 {
		return 0, false, fmt.Errorf("%w: step %s", ErrInvalidWindow, w.Step)
	}
	return step, clamped, nil
}

func (e *RangeEvaluator) evaluateQuery(ctx context.Context, q thanos.Query, w thanos.Window, step time.Duration) queryOutcome {
	var o queryOutcome
	id := q.Entry.Definition.PerformanceMeasureDefinitionId
	miss := func(code Code, detail string) {
		o.missing = append(o.missing, thanos.Missing{Object: q.Target.Object, DefinitionID: &id, Reason: string(code)})
		o.codes = append(o.codes, code)
		slog.DebugContext(ctx, "Measurement unavailable", slog.String("definitionId", id.String()),
			slog.String("objectId", q.Target.Object.ObjectId.String()), slog.String("reason", string(code)),
			slog.String("detail", detail))
	}

	m, ok := e.Catalog.ByID(id.String())
	if !ok {
		miss(CodeUnknownDefinition, "no such definition in the catalog")
		return o
	}
	if m.Disabled != "" {
		// A disabled mapping must not be evaluated. Check it before target
		// identity so it is never misreported as missing coverage.
		miss(CodeDisabled, fmt.Sprintf("%s: %s", resolver.ErrDisabled, m.Disabled))
		return o
	}
	if !identifiesNode(q.Target) {
		// Without a node matcher every node target would issue the same query
		// and accept every node's series: report it rather than misattribute.
		miss(CodeNoSeriesResolved, "recipe has no node identity label")
		return o
	}

	covered := false
	for _, b := range q.Bindings {
		start, end, ok := coverage(w, b, q.Target.CollectingCluster)
		if !ok {
			continue
		}
		covered = true
		query, err := e.render(m, q.Target, b)
		if err != nil {
			miss(renderCode(err), err.Error())
			return o // the recipe cannot run against any binding
		}
		res, err := e.Querier.QueryRange(ctx, query, start, end, step)
		if err != nil {
			miss(CodeQueryFailed, err.Error())
			continue
		}
		samples, dropped, code, detail := e.project(ctx, m, q, res)
		if len(samples) == 0 {
			miss(code, detail)
			continue
		}
		o.samples = append(o.samples, samples...)
		// Some grid steps produced nothing: report each at its time so the job
		// is degraded for that gap, not running or reporting a whole-window
		// outage.
		gaps := missingSteps(q.Target, id, start, end, step, samples, dropped)
		for _, g := range gaps {
			o.missing = append(o.missing, g)
			o.codes = append(o.codes, Code(g.Reason))
		}
	}
	if !covered {
		miss(CodeDataUnavailable, "no verified source binding covers the window")
	}
	return o
}

// coverage clips the window to a binding's validity. ok is false when the
// binding is for another collecting cluster or misses the window entirely.
func coverage(w thanos.Window, b pmdictionary.SourceBinding, collecting string) (start, end time.Time, ok bool) {
	if b.CollectingCluster != "" && b.CollectingCluster != collecting {
		return time.Time{}, time.Time{}, false
	}
	start, end = w.Start, w.End
	if b.ValidFrom.After(start) {
		start = b.ValidFrom
	}
	if b.ValidUntil != nil && b.ValidUntil.Before(end) {
		end = *b.ValidUntil
	}
	return start, end, !end.Before(start)
}

// missingSteps returns one Missing per evaluation step in [start, end] at step
// that produced no attributed sample for an expected dimension. Expected
// dimensions are those observed anywhere in the window: a dimension that stops
// reporting is a gap even when sibling dimensions cover the step, so one
// series cannot mask another's missing coverage. The reason is the step's
// dropped code when it returned samples that were rejected, and
// DATA_UNAVAILABLE when Thanos returned nothing for it, so each gap keeps its
// evaluation time.
func missingSteps(t resolver.Target, id uuid.UUID, start, end time.Time, step time.Duration,
	produced []thanos.EvaluatedSample, dropped map[int64]Code) []thanos.Missing {
	expected := map[string]map[string]string{}
	present := map[int64]map[string]bool{}
	for _, s := range produced {
		k := labelString(s.Dimensions)
		expected[k] = s.Dimensions
		at := s.EvaluationTime.UnixMilli()
		if present[at] == nil {
			present[at] = map[string]bool{}
		}
		present[at][k] = true
	}
	dimensions := slices.Sorted(maps.Keys(expected))
	var gaps []thanos.Missing
	for at := start; !at.After(end); at = at.Add(step) {
		ms := at.UnixMilli()
		reason := cmp.Or(dropped[ms], CodeDataUnavailable)
		for _, k := range dimensions {
			if present[ms][k] {
				continue
			}
			missingAt := at
			gaps = append(gaps, thanos.Missing{
				Object:         t.Object,
				DefinitionID:   &id,
				EvaluationTime: &missingAt,
				Dimensions:     expected[k],
				Reason:         string(reason),
			})
		}
	}
	return gaps
}

// identifiesNode reports whether a target can tell its series apart from its
// siblings'. A ClusterResource target without a node identity matcher would
// accept every node's series in its cluster.
func identifiesNode(t resolver.Target) bool {
	if t.Object.ObjectClass != pm.ObjectClass(pmdictionary.ClassClusterResource) {
		return true
	}
	return slices.ContainsFunc(pmdictionary.NodeIdentityLabels, func(l string) bool { return t.Matchers[l] != "" })
}

// render scopes the recipe to the target's literal matchers. The binding's
// matchers fill ${sourceScope} when the recipe declares a source requirement;
// otherwise they narrow ${scope} directly.
func (e *RangeEvaluator) render(m *pmdictionary.Recipe, t resolver.Target, b pmdictionary.SourceBinding) (string, error) {
	scope := maps.Clone(t.Matchers)
	if scope == nil {
		scope = map[string]string{}
	}
	opts := e.Render
	if req := m.SourceScopeRequirement; req != nil {
		opts.SourceBindings = map[string]resolver.SourceBinding{req.Channel: {Matchers: b.Matchers}}
	} else {
		maps.Copy(scope, b.Matchers)
	}
	selector := strings.TrimPrefix(resolver.SourceBinding{Matchers: scope}.Selector(), ",")
	query, err := resolver.Render(m, selector, opts)
	if err != nil {
		return "", fmt.Errorf("render %s: %w", m.Name, err)
	}
	return query, nil
}

// project validates each step of a range result and attributes it to the
// query's target. dropped holds each step that returned samples but produced
// nothing, with its reason. When nothing usable remains it also returns the
// code explaining why, for a whole-window Missing.
func (e *RangeEvaluator) project(ctx context.Context, m *pmdictionary.Recipe, q thanos.Query,
	res thanos.RangeResult) (out []thanos.EvaluatedSample, dropped map[int64]Code, code Code, detail string) {
	// Keyed by Unix milliseconds: time.Time keys also compare location.
	byStep := map[int64][]thanos.Sample{}
	for _, s := range res.Series {
		for _, p := range s.Points {
			byStep[p.Timestamp.UnixMilli()] = append(byStep[p.Timestamp.UnixMilli()], p)
		}
	}
	if len(byStep) == 0 {
		return nil, nil, CodeDataUnavailable, "query returned no series"
	}

	id := q.Entry.Definition.PerformanceMeasureDefinitionId
	unit := e.Catalog.Unit(m)
	dropped = map[int64]Code{}
	unresolved := 0
	for _, at := range slices.Sorted(maps.Keys(byStep)) {
		// Attribute each sample to this target before validation: another
		// target's series must never be projected as this target's reading.
		own := make([]thanos.Sample, 0, len(byStep[at]))
		for _, s := range byStep[at] {
			if !ownedBy(q.Target, s.Labels) {
				unresolved++
				continue
			}
			own = append(own, s)
		}
		if len(own) == 0 {
			dropped[at] = CodeNoSeriesResolved
			continue
		}
		series, diags, err := Normalize(m, unit, own, e.Validate)
		for _, d := range diags {
			slog.DebugContext(ctx, "Measurement diagnostic", slog.String("definitionId", id.String()),
				slog.String("code", string(d.Code)), slog.String("message", d.Message))
		}
		if err != nil {
			dropped[at] = CodeAmbiguousSeries
			code, detail = CodeAmbiguousSeries, err.Error()
			continue
		}
		for _, s := range series {
			out = append(out, thanos.EvaluatedSample{
				Object:         q.Target.Object,
				DefinitionID:   id,
				EvaluationTime: s.Timestamp,
				Value:          s.Value,
				Dimensions:     s.Dimensions,
				IsSuspect:      s.Suspect,
			})
		}
	}
	if unresolved > 0 {
		// Foreign samples beside owned ones only matter where they left a step
		// empty, and dropped already records those steps.
		slog.DebugContext(ctx, "Samples not attributed to the target", slog.String("definitionId", id.String()),
			slog.String("objectId", q.Target.Object.ObjectId.String()), slog.Int("samples", unresolved))
		if code == "" {
			code, detail = CodeNoSeriesResolved, fmt.Sprintf("%d samples could not be attributed to the target", unresolved)
		}
	}
	if len(out) == 0 && code == "" {
		code, detail = CodeDataUnavailable, "no usable series after validation"
	}
	return out, dropped, code, detail
}

// ownedBy reports whether a series' labels prove it belongs to target: every
// matcher the target was built with must match, and a forwarding clusterID,
// when present, must name the target's provisioned cluster. Physical-server
// series are collected by the hub and carry its clusterID, so they are exempt
// from that cross-check.
func ownedBy(t resolver.Target, labels map[string]string) bool {
	if id := labels[ClusterIDLabel]; id != "" && t.ProvisionedClusterID != uuid.Nil &&
		t.Object.ObjectClass != pm.ObjectClass(pmdictionary.ClassResource) &&
		!strings.EqualFold(id, t.ProvisionedClusterID.String()) {
		return false
	}
	for label, want := range t.Matchers {
		got := labels[label]
		if got == "" {
			return false // the series cannot prove it belongs to the target
		}
		if slices.Contains(pmdictionary.NodeIdentityLabels, label) {
			if !resolver.MatchesNodeName(want, got) {
				return false
			}
			continue
		}
		if got != want {
			return false
		}
	}
	return true
}
