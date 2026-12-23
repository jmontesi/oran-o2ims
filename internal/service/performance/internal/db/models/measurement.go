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
	ID           uuid.UUID                `db:"id"`
	Version      int64                    `db:"version"`
	Definition   pm.MeasurementJobRequest `db:"definition"`
	State        pm.JobState              `db:"state"`
	Status       pm.JobStatus             `db:"status"`
	Preinstalled bool                     `db:"preinstalled"`
	// The requested schedule may differ from when evaluation actually stops.
	Suspension *pm.MeasurementJobSuspendRequest `db:"suspension"`
	// Set when evaluation stops on suspension. Clear on resume and keep on deprecation.
	LastActiveAt *time.Time `db:"last_active_at"`
}

func (MeasurementJob) TableName() string  { return "measurement_job" }
func (MeasurementJob) PrimaryKey() string { return "id" }
func (MeasurementJob) OnConflict() string { return "" }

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
