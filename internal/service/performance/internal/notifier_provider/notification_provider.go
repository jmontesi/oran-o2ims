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
)

// OutboxRepository is the persistence needed by the notification adapter.
type OutboxRepository interface {
	PendingReports(context.Context) ([]models.OutboxEntry, error)
	DeleteReport(context.Context, uuid.UUID) error
	AcknowledgeReport(context.Context, uuid.UUID) error
}

// NotificationProvider exposes addressed performance reports to the common
// notifier and supports confirmed, atomic acknowledgment.
type NotificationProvider struct {
	Repository OutboxRepository
}

var _ notifier.NotificationProvider = (*NotificationProvider)(nil)
var _ notifier.ConfirmedNotificationProvider = (*NotificationProvider)(nil)

// GetNotifications loads the current pending set. CNF-31565 must page this
// recovery path before it is used with a large backlog.
func (p *NotificationProvider) GetNotifications(ctx context.Context) ([]notifier.Notification, error) {
	entries, err := p.Repository.PendingReports(ctx)
	if err != nil {
		return nil, fmt.Errorf("get pending reports: %w", err)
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
