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
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

type fakeOutboxRepository struct {
	entries         []models.OutboxEntry
	deleted         []uuid.UUID
	acknowledged    []uuid.UUID
	released        []uuid.UUID
	claimers        []uuid.UUID
	releaseClaimers []uuid.UUID
	limits          []int
}

func (f *fakeOutboxRepository) ClaimPendingReports(
	_ context.Context, claimerID uuid.UUID, limit int,
) ([]models.OutboxEntry, error) {
	f.claimers = append(f.claimers, claimerID)
	f.limits = append(f.limits, limit)
	return f.entries, nil
}

func (f *fakeOutboxRepository) ReleaseReportClaim(_ context.Context, claimerID, reportID uuid.UUID) error {
	f.releaseClaimers = append(f.releaseClaimers, claimerID)
	f.released = append(f.released, reportID)
	return nil
}

func (f *fakeOutboxRepository) DeleteReport(_ context.Context, id uuid.UUID) error {
	f.deleted = append(f.deleted, id)
	return nil
}

func (f *fakeOutboxRepository) AcknowledgeReport(_ context.Context, id uuid.UUID) error {
	f.acknowledged = append(f.acknowledged, id)
	return nil
}

func TestNotificationProviderClaimsAndReleases(t *testing.T) {
	g := NewWithT(t)
	claimerID := uuid.New()
	reportID, subID := uuid.New(), uuid.New()
	report := pm.PerformanceMeasurementReport{
		PerformanceSubscriptionId: subID,
		GlobalCloudId:             uuid.New(),
		NotificationTime:          time.Now().UTC(),
	}
	repository := &fakeOutboxRepository{entries: []models.OutboxEntry{{
		ID: reportID, SequenceID: 7, SubscriptionID: subID, Report: report, CreatedAt: time.Now().UTC(),
	}}}
	provider := NewNotificationProvider(repository, claimerID)

	notifications, err := provider.GetNotifications(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(notifications).To(HaveLen(1))
	g.Expect(notifications[0].NotificationID).To(Equal(reportID))
	g.Expect(notifications[0].SequenceID).To(Equal(7))
	g.Expect(notifications[0].Payload).To(Equal(report))
	g.Expect(repository.claimers).To(Equal([]uuid.UUID{claimerID}))
	g.Expect(repository.limits).To(Equal([]int{repo.OutboxClaimBatchSize}))

	g.Expect(provider.ReleaseNotification(t.Context(), reportID)).To(Succeed())
	g.Expect(repository.releaseClaimers).To(Equal([]uuid.UUID{claimerID}))
	g.Expect(repository.released).To(Equal([]uuid.UUID{reportID}))

	g.Expect(provider.AcknowledgeNotification(t.Context(), reportID)).To(Succeed())
	g.Expect(repository.acknowledged).To(Equal([]uuid.UUID{reportID}))
	g.Expect(provider.DeleteNotification(t.Context(), reportID)).To(Succeed())
	g.Expect(repository.deleted).To(Equal([]uuid.UUID{reportID}))
}
