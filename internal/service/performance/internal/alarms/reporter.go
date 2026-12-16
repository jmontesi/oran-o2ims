/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package alarms defines the performance producer's integration with alarms-server.
package alarms

import (
	"context"

	"github.com/google/uuid"
)

type Kind string

const (
	PerformanceMeasurementJobFailed Kind = "PerformanceMeasurementJobFailed"
	PerformanceDataUnavailable      Kind = "PerformanceDataUnavailable"
)

// AlarmReporter raises or clears a job alarm idempotently by (jobID, kind).
// The same identity correlates retries and recovery at the alarms server.
type AlarmReporter interface {
	RaiseJobAlarm(ctx context.Context, jobID uuid.UUID, kind Kind, detail string) error
	ClearJobAlarm(ctx context.Context, jobID uuid.UUID, kind Kind) error
}
