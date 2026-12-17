/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models

import (
	"time"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
)

// MeasurementJob persists the virtual query definition and lifecycle metadata.
// Resolved resources and sample values are projected on demand.
type MeasurementJob struct {
	ID           uuid.UUID
	Version      int64
	Definition   pm.MeasurementJobRequest
	State        pm.JobState
	Status       pm.JobStatus
	Preinstalled bool
	Suspension   *pm.MeasurementJobSuspendRequest
}

type CollectedMeasurement struct {
	JobID uuid.UUID
	pm.CollectedMeasurement
}

type PerformanceSubscription struct {
	ID          uuid.UUID
	Version     int64
	Definition  pm.PerformanceSubscriptionData
	EventCursor int
}

// OutboxEntry holds one report pending delivery to its originating subscription.
type OutboxEntry struct {
	ID         uuid.UUID
	SequenceID int
	CreatedAt  time.Time
	Report     pm.PerformanceMeasurementReport
}
