/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifierprovider

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

type fakeOutboxRepository struct {
	entries      []models.OutboxEntry
	deleted      []uuid.UUID
	acknowledged []uuid.UUID
}

func (f *fakeOutboxRepository) PendingReports(context.Context) ([]models.OutboxEntry, error) {
	return f.entries, nil
}

func (f *fakeOutboxRepository) DeleteReport(_ context.Context, id uuid.UUID) error {
	f.deleted = append(f.deleted, id)
	return nil
}

func (f *fakeOutboxRepository) AcknowledgeReport(_ context.Context, id uuid.UUID) error {
	f.acknowledged = append(f.acknowledged, id)
	return nil
}

func TestNotificationProvider(t *testing.T) {
	g := NewWithT(t)
	reportID, subID := uuid.New(), uuid.New()
	report := pm.PerformanceMeasurementReport{
		PerformanceSubscriptionId: subID,
		GlobalCloudId:             uuid.New(),
		NotificationTime:          time.Now().UTC(),
	}
	repository := &fakeOutboxRepository{entries: []models.OutboxEntry{{
		ID: reportID, SequenceID: 7, SubscriptionID: subID, Report: report, CreatedAt: time.Now().UTC(),
	}}}
	provider := &NotificationProvider{Repository: repository}

	notifications, err := provider.GetNotifications(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(notifications).To(HaveLen(1))
	g.Expect(notifications[0].NotificationID).To(Equal(reportID))
	g.Expect(notifications[0].SequenceID).To(Equal(7))
	g.Expect(notifications[0].Payload).To(Equal(report))

	g.Expect(provider.AcknowledgeNotification(t.Context(), reportID)).To(Succeed())
	g.Expect(repository.acknowledged).To(Equal([]uuid.UUID{reportID}))
	g.Expect(provider.DeleteNotification(t.Context(), reportID)).To(Succeed())
	g.Expect(repository.deleted).To(Equal([]uuid.UUID{reportID}))
}
