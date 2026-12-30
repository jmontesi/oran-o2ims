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

//go:generate mockgen -destination=generated/mock_performance_repository.generated.go -package=generated . Repository,TransactionRepository

// PageRequest applies selection before paging. Next is opaque to callers.
type PageRequest struct {
	Filter string
	Next   string
}

type Page[T any] struct {
	Items []T
	Next  string
}

// TransactionRepository exposes the operations that are safe to perform in a
// caller-managed transaction. It intentionally stays smaller than Repository
// so transaction callbacks cannot reach unimplemented or unrelated methods.
type TransactionRepository interface {
	NotificationOutbox
	AdvanceSubscriptionCursor(ctx context.Context, id uuid.UUID, sequenceID int) error
	AcknowledgeReport(ctx context.Context, notificationID uuid.UUID) error
	GetOutboxEntry(ctx context.Context, notificationID uuid.UUID) (models.OutboxEntry, error)
	HasEarlierPending(ctx context.Context, subscriptionID uuid.UUID, sequenceID int) (bool, error)
	LockSubscriptionReports(ctx context.Context, subscriptionID uuid.UUID) error
}

// Repository owns durable configuration, lifecycle metadata and pending deliveries.
// The callback passed to InTransaction sees one transaction. Returning an error
// rolls back all changes, including outbox inserts. Updates and deletes check
// expectedVersions with the same semantics as PerformanceServiceConfigurationRepository.
type Repository interface {
	PerformanceServiceConfigurationRepository
	NotificationOutbox
	InTransaction(ctx context.Context, fn func(TransactionRepository) error) error

	ListJobs(context.Context, PageRequest) (Page[models.MeasurementJob], error)
	GetJob(context.Context, uuid.UUID) (*models.MeasurementJob, error)
	CreateJob(context.Context, models.MeasurementJob) (*models.MeasurementJob, error)
	// InitializePreinstalledJobs inserts missing caller-identified jobs and
	// refreshes definitions of existing preinstalled jobs without changing
	// consumer-created jobs or lifecycle state/history.
	InitializePreinstalledJobs(ctx context.Context, jobs []models.MeasurementJob) error
	UpdateJob(ctx context.Context, job models.MeasurementJob, expectedVersions ...int64) (*models.MeasurementJob, error)
	// PatchJob atomically applies a JSON Merge Patch to a consumer-created job's
	// definition. The original patch preserves explicit nulls and omitted fields.
	PatchJob(ctx context.Context, id uuid.UUID, patch json.RawMessage, expectedVersions ...int64) (*models.MeasurementJob, error)
	DeleteJob(ctx context.Context, id uuid.UUID, expectedVersions ...int64) error
	// DeleteExpiredJobs reads the current retention period and removes expired
	// deprecated jobs and their history in the same transaction.
	// It returns the number deleted and whether this worker ran cleanup.
	DeleteExpiredJobs(ctx context.Context) (int64, bool, error)
	// ApplyDueJobTransitions suspends or resumes jobs whose stored window is
	// due. It returns the number of jobs transitioned.
	ApplyDueJobTransitions(ctx context.Context) (int, error)

	ListCollectedMeasurements(ctx context.Context, jobID uuid.UUID) ([]models.CollectedMeasurement, error)
	// SaveCollectedMeasurement preserves the add/remove history until the job is purged.
	SaveCollectedMeasurement(context.Context, models.CollectedMeasurement) error

	ListSubscriptions(context.Context, PageRequest) (Page[models.PerformanceSubscription], error)
	GetSubscription(context.Context, uuid.UUID) (*models.PerformanceSubscription, error)
	CreateSubscription(context.Context, models.PerformanceSubscription) (*models.PerformanceSubscription, error)
	UpdateSubscription(ctx context.Context, sub models.PerformanceSubscription, expectedVersions ...int64) (*models.PerformanceSubscription, error)
	// PatchSubscription atomically applies a JSON Merge Patch to the subscription
	// definition and preserves the delivery worker's event cursor.
	PatchSubscription(ctx context.Context, id uuid.UUID, patch json.RawMessage, expectedVersions ...int64) (*models.PerformanceSubscription, error)
	DeleteSubscription(ctx context.Context, id uuid.UUID, expectedVersions ...int64) error
	AdvanceSubscriptionCursor(ctx context.Context, id uuid.UUID, sequenceID int) error
	AcknowledgeReport(ctx context.Context, notificationID uuid.UUID) error
	ExpireReports(ctx context.Context) (int64, error)
}

// NotificationOutbox retains addressed webhook reports until common/notifier
// acknowledges delivery. PendingReports returns rows in delivery order.
type NotificationOutbox interface {
	EnqueueReport(context.Context, pm.PerformanceMeasurementReport) error
	PendingReports(context.Context) ([]models.OutboxEntry, error)
	ClaimPendingReports(ctx context.Context, claimerID uuid.UUID, limit int) ([]models.OutboxEntry, error)
	ReleaseReportClaim(ctx context.Context, claimerID, reportID uuid.UUID) error
	DeleteReport(ctx context.Context, notificationID uuid.UUID) error
}
