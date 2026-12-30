/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifierprovider

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

// OutboxRepository is the persistence needed by the notification adapter.
type OutboxRepository interface {
	ClaimPendingReports(ctx context.Context, claimerID uuid.UUID, limit int) ([]models.OutboxEntry, error)
	ReleaseReportClaim(ctx context.Context, claimerID, reportID uuid.UUID) error
	DeleteReport(context.Context, uuid.UUID) error
	AcknowledgeReport(context.Context, uuid.UUID) error
}

// NotificationProvider exposes addressed performance reports to the common
// notifier and supports confirmed, atomic acknowledgment.
type NotificationProvider struct {
	Repository OutboxRepository
	claimerID  uuid.UUID
}

var _ notifier.NotificationProvider = (*NotificationProvider)(nil)
var _ notifier.ConfirmedNotificationProvider = (*NotificationProvider)(nil)
var _ notifier.NotificationReleaser = (*NotificationProvider)(nil)

// NewNotificationProvider creates an adapter that claims reports with the
// same claimer ID used by the performance listener.
func NewNotificationProvider(repository OutboxRepository, claimerID uuid.UUID) *NotificationProvider {
	return &NotificationProvider{
		Repository: repository,
		claimerID:  claimerID,
	}
}

// GetNotifications claims one bounded batch of pending reports in delivery
// order. Claims are released on failed delivery or retried after the lease
// expires.
func (p *NotificationProvider) GetNotifications(ctx context.Context) ([]notifier.Notification, error) {
	entries, err := p.Repository.ClaimPendingReports(ctx, p.claimerID, repo.OutboxClaimBatchSize)
	if err != nil {
		return nil, fmt.Errorf("claim pending reports: %w", err)
	}
	notifications := make([]notifier.Notification, 0, len(entries))
	for _, entry := range entries {
		notifications = append(notifications, notifier.Notification{
			NotificationID: entry.ID,
			SequenceID:     entry.SequenceID,
			Payload:        entry.Report,
		})
	}
	return notifications, nil
}

func (p *NotificationProvider) DeleteNotification(ctx context.Context, notificationID uuid.UUID) error {
	if err := p.Repository.DeleteReport(ctx, notificationID); err != nil {
		return fmt.Errorf("delete report: %w", err)
	}
	return nil
}

func (p *NotificationProvider) AcknowledgeNotification(ctx context.Context, notificationID uuid.UUID) error {
	if err := p.Repository.AcknowledgeReport(ctx, notificationID); err != nil {
		return fmt.Errorf("acknowledge report: %w", err)
	}
	return nil
}

// ReleaseNotification clears this provider's delivery claim so a recovery
// scan can retry the report. It does not advance the subscription cursor.
func (p *NotificationProvider) ReleaseNotification(ctx context.Context, notificationID uuid.UUID) error {
	if err := p.Repository.ReleaseReportClaim(ctx, p.claimerID, notificationID); err != nil {
		return fmt.Errorf("release report claim: %w", err)
	}
	return nil
}
