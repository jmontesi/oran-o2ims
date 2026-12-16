/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package thanos evaluates virtual jobs against ACM's in-cluster querier.
package thanos

import (
	"context"
	"time"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

// Query pairs one inventory target and recipe with the verified source bindings
// covering its evaluation window. Evaluate each binding separately. An empty
// Bindings slice records missing coverage for this target without issuing a query.
type Query struct {
	Target   resolver.Target
	Entry    pmdictionary.Entry
	Bindings []pmdictionary.SourceBinding
}

// Window bounds evaluation and source verification. Clamp Step to IntervalFloor
// and mark coverage degraded when ACM's floor has risen since job creation.
type Window struct {
	Start, End                        time.Time
	Step, IntervalFloor, MaxInputSkew time.Duration
}

type EvaluatedSample struct {
	Object       pm.MeasuredResource
	DefinitionID uuid.UUID
	// SampleTime comes from the verified input samples used to compute Value.
	SampleTime time.Time
	Value      float64
	Dimensions map[string]string
	IsSuspect  bool
}

// Missing identifies unavailable coverage even on a cold start. A nil
// DefinitionID denotes a resource-wide outage. Dimensions may be unknown.
type Missing struct {
	Object       pm.MeasuredResource
	DefinitionID *uuid.UUID
	Dimensions   map[string]string
	Reason       string
}

type Health string

const (
	Running  Health = "RUNNING"
	Degraded Health = "DEGRADED"
	Failed   Health = "FAILED"
)

type Result struct {
	Samples     []EvaluatedSample
	Unavailable []Missing
	Health      Health
}

// Evaluator returns verified source times, dimensional values and partial or
// unavailable coverage. Empty query sets issue no request. A synthetic
// query_range evaluation time cannot establish a source timestamp.
type Evaluator interface {
	Evaluate(context.Context, []Query, Window) (Result, error)
}

// VerifiedSampleTime returns the oldest contributing sample if every required
// input has an observed timestamp within the allowed skew. Callers must supply
// one timestamp for every operand, using the zero time for a missing input.
func VerifiedSampleTime(inputs []time.Time, maxSkew time.Duration) (time.Time, bool) {
	if len(inputs) == 0 || maxSkew < 0 {
		return time.Time{}, false
	}
	oldest, newest := inputs[0], inputs[0]
	for _, t := range inputs {
		if t.IsZero() {
			return time.Time{}, false
		}
		if t.Before(oldest) {
			oldest = t
		}
		if t.After(newest) {
			newest = t
		}
	}
	if newest.Sub(oldest) > maxSkew {
		return time.Time{}, false
	}
	return oldest, true
}
