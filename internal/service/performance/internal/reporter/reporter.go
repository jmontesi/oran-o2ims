/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package reporter schedules subscription ticks and owns per-series reporting state.
package reporter

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

var (
	// ErrReporterNotReady indicates that a holder has no reporter installed.
	ErrReporterNotReady = errors.New("reporter is not ready")
	// ErrAlreadyStarted indicates that Start was called twice.
	ErrAlreadyStarted = errors.New("reporter already started")
)

// Ticker is the subset of time.Ticker used by the scheduler.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// Holder forwards Reporter calls to an engine installed later. It lets the
// management API and lifecycle share one engine even though the DB-backed
// engine is built during setup.
type Holder struct {
	mu       sync.RWMutex
	reporter Reporter
}

func NewHolder() *Holder {
	return &Holder{}
}

func (h *Holder) Set(r Reporter) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reporter = r
}

func (h *Holder) current() (Reporter, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.reporter == nil {
		return nil, ErrReporterNotReady
	}
	return h.reporter, nil
}

func (h *Holder) Start(ctx context.Context) error {
	r, err := h.current()
	if err != nil {
		return err
	}
	if err := r.Start(ctx); err != nil {
		return fmt.Errorf("start reporter: %w", err)
	}
	return nil
}

func (h *Holder) SyncSubscription(ctx context.Context, sub models.PerformanceSubscription) error {
	r, err := h.current()
	if err != nil {
		return err
	}
	if err := r.SyncSubscription(ctx, sub); err != nil {
		return fmt.Errorf("sync subscription %s: %w", sub.ID, err)
	}
	return nil
}

func (h *Holder) RemoveSubscription(ctx context.Context, id uuid.UUID) error {
	r, err := h.current()
	if err != nil {
		return err
	}
	if err := r.RemoveSubscription(ctx, id); err != nil {
		return fmt.Errorf("remove subscription %s: %w", id, err)
	}
	return nil
}

// Reporter runs one active evaluator across replicas. Start blocks until
// cancellation or error. SyncSubscription and RemoveSubscription are idempotent
// and can run concurrently with Start.
type Reporter interface {
	Start(context.Context) error
	SyncSubscription(context.Context, models.PerformanceSubscription) error
	RemoveSubscription(context.Context, uuid.UUID) error
}

// Delivery durably enqueues an addressed webhook report.
type Delivery interface {
	Deliver(context.Context, pm.PerformanceMeasurementReport) error
}

// SeriesKey isolates reporting state between subscriptions, jobs and metrics,
// including multiple disks or mounts on the same object.
type SeriesKey struct {
	SubscriptionID, JobID, ObjectID, DefinitionID uuid.UUID
	ObjectClass                                   pm.ObjectClass
	Dimensions                                    string
}

// NewSeriesKey stably encodes the dimensions projected by the evaluator.
// Escaping keeps distinct label sets distinguishable even when values contain delimiters.
func NewSeriesKey(subscriptionID, jobID uuid.UUID, sample thanos.EvaluatedSample) SeriesKey {
	dimensions := url.Values{}
	for k, v := range sample.Dimensions {
		dimensions.Set(k, v)
	}
	return SeriesKey{
		SubscriptionID: subscriptionID, JobID: jobID, ObjectID: sample.Object.ObjectId,
		ObjectClass: sample.Object.ObjectClass, DefinitionID: sample.DefinitionID, Dimensions: dimensions.Encode(),
	}
}

type SeriesState struct {
	LastEvaluationTime    time.Time
	LastReportedAt        time.Time // Wall clock for heartbeat scheduling.
	LastValue             float64
	LastSample            thanos.EvaluatedSample
	LastReportedSample    thanos.EvaluatedSample
	LastUnavailableStatus string
	LastUnavailableReason string
}

// IsNewEvaluation suppresses repeated and out-of-order evaluation steps across ticks.
// A heartbeat may deliberately re-report a last value with its original time.
func (s SeriesState) IsNewEvaluation(evaluationTime time.Time) bool {
	return evaluationTime.After(s.LastEvaluationTime)
}
