/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

//go:generate mockgen -destination=generated/mock_performance_repository.generated.go -package=generated . Repository

// PageRequest applies selection before paging. Next is opaque to callers.
type PageRequest struct {
	Filter string
	Next   string
}

type Page[T any] struct {
	Items []T
	Next  string
}

// Repository owns durable configuration, lifecycle metadata and pending deliveries.
// The callback passed to InTransaction sees one transaction. Returning an error
// rolls back all changes, including outbox inserts. Updates and deletes check
// expectedVersions with the same semantics as PerformanceServiceConfigurationRepository.
type Repository interface {
	PerformanceServiceConfigurationRepository
	NotificationOutbox
	InTransaction(ctx context.Context, fn func(Repository) error) error

	ListJobs(context.Context, PageRequest) (Page[models.MeasurementJob], error)
	GetJob(context.Context, uuid.UUID) (*models.MeasurementJob, error)
	CreateJob(context.Context, models.MeasurementJob) (*models.MeasurementJob, error)
	UpdateJob(ctx context.Context, job models.MeasurementJob, expectedVersions ...int64) (*models.MeasurementJob, error)
	DeleteJob(ctx context.Context, id uuid.UUID, expectedVersions ...int64) error

	ListCollectedMeasurements(ctx context.Context, jobID uuid.UUID) ([]models.CollectedMeasurement, error)
	SaveCollectedMeasurement(context.Context, models.CollectedMeasurement) error
	DeleteCollectedMeasurement(ctx context.Context, jobID, objectTypeID, definitionID uuid.UUID) error

	ListSubscriptions(context.Context, PageRequest) (Page[models.PerformanceSubscription], error)
	GetSubscription(context.Context, uuid.UUID) (*models.PerformanceSubscription, error)
	CreateSubscription(context.Context, models.PerformanceSubscription) (*models.PerformanceSubscription, error)
	UpdateSubscription(ctx context.Context, sub models.PerformanceSubscription, expectedVersions ...int64) (*models.PerformanceSubscription, error)
	DeleteSubscription(ctx context.Context, id uuid.UUID, expectedVersions ...int64) error
	AdvanceSubscriptionCursor(ctx context.Context, id uuid.UUID, sequenceID int) error
}

// NotificationOutbox retains addressed webhook reports until common/notifier
// acknowledges delivery. PendingReports returns rows in delivery order.
type NotificationOutbox interface {
	EnqueueReport(context.Context, pm.PerformanceMeasurementReport) error
	PendingReports(context.Context) ([]models.OutboxEntry, error)
	DeleteReport(ctx context.Context, notificationID uuid.UUID) error
}
