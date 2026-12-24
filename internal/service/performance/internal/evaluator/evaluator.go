/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

// Code classifies a Rejection or Diagnostic.
type Code string

// Rejection codes. Each says why a definition produced no records.
const (
	CodeUnknownDefinition       Code = "UNKNOWN_DEFINITION"
	CodeEmptyScope              Code = "EMPTY_SCOPE"
	CodeUnresolvedSourceBinding Code = "UNRESOLVED_SOURCE_BINDING"
	CodeUnsupported             Code = "UNSUPPORTED"
	CodeDisabled                Code = "DISABLED"
	CodeQueryFailed             Code = "QUERY_FAILED"
	CodeDataUnavailable         Code = "DATA_UNAVAILABLE"
	CodeAmbiguousSeries         Code = "AMBIGUOUS_SERIES"
	CodeNoSeriesResolved        Code = "NO_SERIES_RESOLVED"
	CodeResolverFailed          Code = "RESOLVER_FAILED"
)

// Diagnostic codes raised by validation and projection.
const (
	DiagInputTimeSkew      Code = "INPUT_TIME_SKEW"
	DiagUnresolvedIdentity Code = "UNRESOLVED_IDENTITY"
	DiagNonFinite          Code = "NON_FINITE_VALUE"
	DiagMissingID          Code = "MISSING_IDENTITY_LABEL"
	DiagDeduplicated       Code = "DEDUPLICATED_EQUIVALENT_SERIES"
	DiagOutOfRange         Code = "VALUE_OUT_OF_UNIT_RANGE"
	DiagPercentAsRatio     Code = "PERCENT_LOOKS_LIKE_RATIO"
	DiagUnitConverted      Code = "UNIT_CONVERTED"
)

// Status is the job status derived from one evaluation (proposal §5.6). It is
// the scaffold's thanos.Health, so both evaluators report the same values.
type Status = thanos.Health

// Job statuses derived from evaluation.
const (
	StatusRunning  = thanos.Running
	StatusDegraded = thanos.Degraded
	StatusFailed   = thanos.Failed
)

// ErrIncompleteEngine is returned when an Engine is missing a required field.
var ErrIncompleteEngine = errors.New("incomplete engine")

// Rejection says why a definition yielded no records.
type Rejection struct {
	DefinitionID string
	Name         string
	Code         Code
	Detail       string
}

// Diagnostic is a non-fatal note about one definition.
type Diagnostic struct {
	DefinitionID string
	Name         string
	Code         Code
	Message      string
}

// Request is one evaluation: which definitions, over which scope, at what time.
type Request struct {
	JobID         string
	DefinitionIDs []string
	Criteria      resolver.ScopeCriteria
	At            time.Time
}

// Result is the outcome of one evaluation.
type Result struct {
	Records     []Record
	Rejections  []Rejection
	Diagnostics []Diagnostic
	Status      Status
}

// Engine evaluates measurement requests. It is stateless; the reporter owns
// scheduling and the per-subscription state.
type Engine struct {
	Catalog  *pmdictionary.Store
	Querier  thanos.Querier
	Resolver *resolver.Resolver
	Render   resolver.Options
	Validate Options
}

func (e *Engine) validate() error {
	switch {
	case e.Catalog == nil:
		return fmt.Errorf("%w: Catalog", ErrIncompleteEngine)
	case e.Querier == nil:
		return fmt.Errorf("%w: Querier", ErrIncompleteEngine)
	case e.Resolver == nil:
		return fmt.Errorf("%w: Resolver", ErrIncompleteEngine)
	}
	return nil
}

// Evaluate runs one tick. Per-definition failures become Rejections; the
// returned error is only for an incomplete engine.
func (e *Engine) Evaluate(ctx context.Context, req Request) (Result, error) {
	if err := e.validate(); err != nil {
		return Result{}, err
	}

	scope, err := e.Resolver.Resolve(ctx, req.Criteria)
	if err != nil {
		return Result{}, fmt.Errorf("resolve scope: %w", err)
	}

	var result Result
	if scope.Empty() {
		for _, id := range req.DefinitionIDs {
			result.Rejections = append(result.Rejections, Rejection{
				DefinitionID: id,
				Name:         e.definitionName(id),
				Code:         CodeEmptyScope,
				Detail:       "scope resolved to no objects",
			})
		}
		result.Status = deriveStatus(result)
		return result, nil
	}

	for _, id := range req.DefinitionIDs {
		e.evaluateDefinition(ctx, req, scope, id, &result)
	}
	result.Status = deriveStatus(result)
	return result, nil
}

func (e *Engine) evaluateDefinition(ctx context.Context, req Request, scope resolver.Scope, id string, result *Result) {
	m, ok := e.Catalog.ByID(id)
	if !ok {
		result.Rejections = append(result.Rejections, Rejection{DefinitionID: id, Code: CodeUnknownDefinition, Detail: "no such definition in the catalog"})
		return
	}
	if m.Disabled != "" {
		// A disabled mapping must not be evaluated, so report it before scope
		// checks that would misclassify it as a health failure.
		result.reject(m, CodeDisabled, fmt.Sprintf("%s: %s", resolver.ErrDisabled, m.Disabled))
		return
	}

	matchers, err := scope.Matchers(m)
	if err != nil {
		result.reject(m, renderCode(err), err.Error())
		return
	}

	query, err := resolver.Render(m, matchers, e.Render)
	if err != nil {
		result.reject(m, renderCode(err), err.Error())
		return
	}

	res, err := e.Querier.Query(ctx, query, req.At)
	if err != nil {
		result.reject(m, CodeQueryFailed, err.Error())
		return
	}
	if len(res.Samples) == 0 {
		result.reject(m, CodeDataUnavailable, "query returned no series")
		return
	}

	series, diags, err := Normalize(m, e.Catalog.Unit(m), res.Samples, e.Validate)
	for _, d := range diags {
		result.diagnose(m, d.Code, d.Message)
	}
	if err != nil {
		code := CodeQueryFailed
		if errors.Is(err, ErrAmbiguousSeries) {
			code = CodeAmbiguousSeries
		}
		result.reject(m, code, err.Error())
		return
	}
	if len(series) == 0 {
		result.reject(m, CodeDataUnavailable, "no usable series after validation")
		return
	}

	if diag, ok := checkInputSkew(m, series, e.Validate.SkewTolerance()); ok {
		result.diagnose(m, DiagInputTimeSkew, diag)
	}

	records, unresolved, err := Project(ctx, e.Resolver, req.JobID, m, series)
	if err != nil {
		result.reject(m, CodeResolverFailed, err.Error())
		return
	}
	for _, u := range unresolved {
		result.diagnose(m, DiagUnresolvedIdentity, fmt.Sprintf("no inventory object for %s", labelString(u.Identity)))
	}
	if len(records) == 0 {
		result.reject(m, CodeNoSeriesResolved, "no series mapped to an inventory object")
		return
	}
	result.Records = append(result.Records, records...)
}

func (e *Engine) definitionName(id string) string {
	if m, ok := e.Catalog.ByID(id); ok {
		return m.Name
	}
	return ""
}

func (r *Result) reject(m *pmdictionary.Recipe, code Code, detail string) {
	r.Rejections = append(r.Rejections, Rejection{DefinitionID: m.DefinitionID, Name: m.Name, Code: code, Detail: detail})
}

func (r *Result) diagnose(m *pmdictionary.Recipe, code Code, message string) {
	r.Diagnostics = append(r.Diagnostics, Diagnostic{DefinitionID: m.DefinitionID, Name: m.Name, Code: code, Message: message})
}

func renderCode(err error) Code {
	switch {
	case errors.Is(err, resolver.ErrDisabled):
		return CodeDisabled
	case errors.Is(err, resolver.ErrUnresolvedSourceBinding):
		return CodeUnresolvedSourceBinding
	case errors.Is(err, resolver.ErrEmptyScope):
		return CodeEmptyScope
	default:
		return CodeUnsupported
	}
}

// checkInputSkew flags a multi-source mapping whose latest samples are farther
// apart than tolerance. It reports the spread but does not withhold records in
// the MVP; withholding is a per-mapping catalog policy decision.
func checkInputSkew(m *pmdictionary.Recipe, series []Series, tolerance time.Duration) (string, bool) {
	if len(m.SourceMetrics) < 2 || len(series) < 2 {
		return "", false
	}
	earliest, latest := series[0].Timestamp, series[0].Timestamp
	for _, s := range series[1:] {
		if s.Timestamp.Before(earliest) {
			earliest = s.Timestamp
		}
		if s.Timestamp.After(latest) {
			latest = s.Timestamp
		}
	}
	if spread := latest.Sub(earliest); spread > tolerance {
		return fmt.Sprintf("source samples span %s, over the %s tolerance", spread, tolerance), true
	}
	return "", false
}

// deriveStatus maps one evaluation to a job status (proposal §5.6, §5.8.6):
// RUNNING when records are produced with no health rejection, DEGRADED on
// partial coverage (some records with a health rejection, or
// DATA_UNAVAILABLE), FAILED when nothing could run or Thanos was unreachable.
// A configuration rejection (a disabled or unsupported mapping) is reported
// but does not degrade health.
func deriveStatus(r Result) Status {
	codes := make([]Code, len(r.Rejections))
	for i, rej := range r.Rejections {
		codes[i] = rej.Code
	}
	return status(len(r.Records) > 0, codes)
}

// status applies deriveStatus's rules to whether anything was produced and the
// codes of what was not.
func status(produced bool, codes []Code) Status {
	if produced {
		if slices.ContainsFunc(codes, func(c Code) bool { return !isConfigRejection(c) }) {
			return StatusDegraded
		}
		return StatusRunning
	}
	if len(codes) == 0 {
		return StatusFailed // nothing was evaluated
	}
	if slices.ContainsFunc(codes, isFatalRejection) || slices.ContainsFunc(codes, isNoDataRejection) {
		return StatusFailed
	}
	return StatusDegraded
}

// isNoDataRejection reports a definition that produced nothing because the data
// it needs is absent: no covering source, no usable series, or every expected
// step missing. Proposal §5.6 puts that at FAILED; DEGRADED is for partial data.
func isNoDataRejection(code Code) bool {
	switch code {
	case CodeDataUnavailable, CodeNoSeriesResolved:
		return true
	}
	return false
}

// isFatalRejection reports a rejection that means nothing could be evaluated:
// Thanos or the inventory was unreachable, or the request named nothing usable.
func isFatalRejection(code Code) bool {
	switch code {
	case CodeQueryFailed, CodeEmptyScope, CodeUnknownDefinition, CodeResolverFailed:
		return true
	}
	return false
}

// isConfigRejection reports a mapping that was deliberately skipped: a catalog
// disable or a step this MVP does not implement. These do not reflect data health.
func isConfigRejection(code Code) bool {
	return code == CodeDisabled || code == CodeUnsupported
}
