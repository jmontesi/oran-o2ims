/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

//go:generate mockgen -destination=generated/mock_performance_repository.generated.go -package=generated . Repository

// PageRequest applies selection before paging. Next is opaque to callers.
// Both collections return rows in ascending UUID order across pages so the
// API can merge catalog jobs and resume after the last matching ID.
type PageRequest struct {
	Filter string
	Next   string
}

type Page[T any] struct {
	Items []T
	Next  string
}

// ManagementRepository supplies the durable operations used by the management API.
// When expectedVersions is nonempty, the stored version must match one of the
// supplied versions at write time.
type ManagementRepository interface {
	PerformanceServiceConfigurationRepository

	ListJobs(context.Context, PageRequest) (Page[models.MeasurementJob], error)
	GetJob(context.Context, uuid.UUID) (*models.MeasurementJob, error)
	CreateJob(context.Context, models.MeasurementJob) (*models.MeasurementJob, error)
	UpdateJob(ctx context.Context, job models.MeasurementJob, expectedVersions ...int64) (*models.MeasurementJob, error)
	// PatchJob atomically applies a JSON Merge Patch to a consumer-created job's
	// definition. The original patch preserves explicit nulls and omitted fields.
	PatchJob(ctx context.Context, id uuid.UUID, patch json.RawMessage, expectedVersions ...int64) (*models.MeasurementJob, error)

	ListCollectedMeasurements(ctx context.Context, jobID uuid.UUID) ([]models.CollectedMeasurement, error)

	ListSubscriptions(context.Context, PageRequest) (Page[models.PerformanceSubscription], error)
	GetSubscription(context.Context, uuid.UUID) (*models.PerformanceSubscription, error)
	CreateSubscription(context.Context, models.PerformanceSubscription) (*models.PerformanceSubscription, error)
	// PatchSubscription atomically applies a JSON Merge Patch to the subscription
	// definition and preserves the delivery worker's event cursor.
	PatchSubscription(ctx context.Context, id uuid.UUID, patch json.RawMessage, expectedVersions ...int64) (*models.PerformanceSubscription, error)
	DeleteSubscription(ctx context.Context, id uuid.UUID, expectedVersions ...int64) error
}

// Repository owns durable configuration, lifecycle metadata and pending deliveries.
// The callback passed to InTransaction sees one transaction. Returning an error
// rolls back all changes, including outbox inserts.
type Repository interface {
	ManagementRepository
	NotificationOutbox
	InTransaction(ctx context.Context, fn func(Repository) error) error

	// DeleteExpiredJobs reads the current retention period and removes expired
	// deprecated jobs and their history in the same transaction.
	// It returns the number deleted and whether this worker ran cleanup.
	DeleteExpiredJobs(ctx context.Context) (int64, bool, error)
	// SaveCollectedMeasurement preserves the add/remove history until the job is purged.
	SaveCollectedMeasurement(context.Context, models.CollectedMeasurement) error
	// UpdateSubscription checks expectedVersions as described by ManagementRepository.
	UpdateSubscription(ctx context.Context, sub models.PerformanceSubscription, expectedVersions ...int64) (*models.PerformanceSubscription, error)
	AdvanceSubscriptionCursor(ctx context.Context, id uuid.UUID, sequenceID int) error
}

// NotificationOutbox retains addressed webhook reports until common/notifier
// acknowledges delivery. PendingReports returns rows in delivery order.
type NotificationOutbox interface {
	EnqueueReport(context.Context, pm.PerformanceMeasurementReport) error
	PendingReports(context.Context) ([]models.OutboxEntry, error)
	DeleteReport(ctx context.Context, notificationID uuid.UUID) error
}
