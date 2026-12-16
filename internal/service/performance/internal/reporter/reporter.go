/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package reporter schedules subscription ticks and owns per-series reporting state.
package reporter

import (
	"context"
	"net/url"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

// Reporter runs one active evaluator across replicas. Start blocks until
// cancellation or error. SyncSubscription and RemoveSubscription are idempotent
// and can run concurrently with Start.
type Reporter interface {
	Start(context.Context) error
	SyncSubscription(context.Context, models.PerformanceSubscription) error
	RemoveSubscription(context.Context, uuid.UUID) error
}

// Delivery accepts an addressed report, either durably enqueuing a webhook or
// publishing to a stream. Advance the series watermark only after success.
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
	LastReportedSampleTime time.Time
	LastReportedAt         time.Time // Wall clock for heartbeat scheduling.
	LastValue              float64
}

// IsNewSample suppresses repeated and out-of-order source samples across ticks.
// A heartbeat may deliberately re-report a last value with its original time.
func (s SeriesState) IsNewSample(sampleTime time.Time) bool {
	return sampleTime.After(s.LastReportedSampleTime)
}
