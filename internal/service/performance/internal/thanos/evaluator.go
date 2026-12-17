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
// covering its evaluation window. Group targets for the same recipe, collecting
// cluster, verified binding and covered window into one range query. Keep each
// target for attribution and missing coverage. Empty Bindings means no query for
// that target.
type Query struct {
	Target   resolver.Target
	Entry    pmdictionary.Entry
	Bindings []pmdictionary.SourceBinding
}

// Window bounds evaluation and source verification. Clamp Step to IntervalFloor
// and mark coverage degraded when ACM's floor has risen since job creation.
type Window struct {
	Start, End          time.Time
	Step, IntervalFloor time.Duration
}

type EvaluatedSample struct {
	Object       pm.MeasuredResource
	DefinitionID uuid.UUID
	// EvaluationTime is the query_range step timestamp, including for multi-input recipes.
	EvaluationTime time.Time
	Value          float64
	Dimensions     map[string]string
	IsSuspect      bool
}

// Missing identifies unavailable coverage even on a cold start. A nil
// DefinitionID denotes a resource-wide outage. Dimensions may be unknown.
type Missing struct {
	Object       pm.MeasuredResource
	DefinitionID *uuid.UUID
	// EvaluationTime identifies the missing grid step. Nil denotes a whole-window outage.
	EvaluationTime *time.Time
	Dimensions     map[string]string
	Reason         string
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

// Evaluator returns the values and coverage at each evaluation step.
// An empty query set issues no request.
type Evaluator interface {
	Evaluate(context.Context, []Query, Window) (Result, error)
}
