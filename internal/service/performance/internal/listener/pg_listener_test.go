/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package listener

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

type claimCall struct {
	claimerID uuid.UUID
	limit     int
}

type releaseCall struct {
	claimerID uuid.UUID
	reportID  uuid.UUID
}

type fakeOutboxRepository struct {
	mu          sync.Mutex
	batches     [][]models.OutboxEntry
	claims      []claimCall
	releases    []releaseCall
	expireCalls int
}

func (f *fakeOutboxRepository) ClaimPendingReports(
	_ context.Context, claimerID uuid.UUID, limit int,
) ([]models.OutboxEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims = append(f.claims, claimCall{claimerID: claimerID, limit: limit})
	if len(f.batches) == 0 {
		return nil, nil
	}
	batch := f.batches[0]
	f.batches = f.batches[1:]
	return batch, nil
}

func (f *fakeOutboxRepository) ReleaseReportClaim(
	_ context.Context, claimerID, reportID uuid.UUID,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releases = append(f.releases, releaseCall{claimerID: claimerID, reportID: reportID})
	return nil
}

func (f *fakeOutboxRepository) ExpireReports(context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.expireCalls++
	return 0, nil
}

type recordingSink struct {
	mu            sync.Mutex
	notifications []notifier.Notification
	onNotify      func()
}

func (s *recordingSink) Notify(_ context.Context, notification *notifier.Notification) {
	s.mu.Lock()
	s.notifications = append(s.notifications, *notification)
	s.mu.Unlock()
	if s.onNotify != nil {
		s.onNotify()
	}
}

func outboxEntry(subscriptionID uuid.UUID, sequenceID int) models.OutboxEntry {
	return models.OutboxEntry{
		ID:             uuid.New(),
		SequenceID:     sequenceID,
		SubscriptionID: subscriptionID,
		Report: pm.PerformanceMeasurementReport{
			PerformanceSubscriptionId: subscriptionID,
			GlobalCloudId:             uuid.New(),
		},
	}
}

func TestRecoverClaimsBatchesAndExpires(t *testing.T) {
	g := NewWithT(t)
	claimerID := uuid.New()
	firstSub, secondSub := uuid.New(), uuid.New()
	first := outboxEntry(firstSub, 1)
	second := outboxEntry(secondSub, 2)
	third := outboxEntry(firstSub, 3)
	repository := &fakeOutboxRepository{batches: [][]models.OutboxEntry{
		{first, second},
		{third},
	}}
	sink := &recordingSink{}
	listener := NewListener(repository, sink, claimerID)

	g.Expect(listener.Recover(t.Context())).To(Succeed())

	g.Expect(sink.notifications).To(HaveLen(3))
	g.Expect(sink.notifications[0].NotificationID).To(Equal(first.ID))
	g.Expect(sink.notifications[0].SequenceID).To(Equal(first.SequenceID))
	g.Expect(sink.notifications[0].Payload).To(Equal(first.Report))
	g.Expect(sink.notifications[1].NotificationID).To(Equal(second.ID))
	g.Expect(sink.notifications[2].NotificationID).To(Equal(third.ID))

	// The third claim observes the empty batch that ends the scan.
	g.Expect(repository.claims).To(HaveLen(3))
	for _, call := range repository.claims {
		g.Expect(call.claimerID).To(Equal(claimerID))
		g.Expect(call.limit).To(Equal(repo.OutboxClaimBatchSize))
	}
	g.Expect(repository.expireCalls).To(Equal(1))
}

func TestRecoverSkipsReportReleasedDuringSameScan(t *testing.T) {
	g := NewWithT(t)
	entry := outboxEntry(uuid.New(), 1)
	// Simulate a sink that releases its claim while the scan is notifying.
	// The next claim then returns the same report again.
	repository := &fakeOutboxRepository{batches: [][]models.OutboxEntry{
		{entry},
		{entry},
	}}
	sink := &recordingSink{}
	claimerID := uuid.New()
	listener := NewListener(repository, sink, claimerID)

	g.Expect(listener.Recover(t.Context())).To(Succeed())

	g.Expect(sink.notifications).To(HaveLen(1))
	g.Expect(sink.notifications[0].NotificationID).To(Equal(entry.ID))
	// The duplicate-only batch releases the re-claimed report and ends the
	// scan without another claim.
	g.Expect(repository.claims).To(HaveLen(2))
	g.Expect(repository.releases).To(Equal([]releaseCall{{claimerID: claimerID, reportID: entry.ID}}))
	g.Expect(repository.expireCalls).To(Equal(1))
}

func TestRecoverIsIdempotent(t *testing.T) {
	g := NewWithT(t)
	entry := outboxEntry(uuid.New(), 1)
	repository := &fakeOutboxRepository{batches: [][]models.OutboxEntry{{entry}}}
	sink := &recordingSink{}
	listener := NewListener(repository, sink, uuid.New())

	g.Expect(listener.Recover(t.Context())).To(Succeed())
	g.Expect(listener.Recover(t.Context())).To(Succeed())

	g.Expect(sink.notifications).To(HaveLen(1))
	g.Expect(sink.notifications[0].NotificationID).To(Equal(entry.ID))
	g.Expect(repository.expireCalls).To(Equal(2))
}

func TestRecoverStopsOnContextCancellation(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	repository := &fakeOutboxRepository{batches: [][]models.OutboxEntry{
		{outboxEntry(uuid.New(), 1)},
	}}
	sink := &recordingSink{}
	listener := NewListener(repository, sink, uuid.New())

	g.Expect(listener.Recover(ctx)).To(Succeed())
	g.Expect(repository.claims).To(BeEmpty())
	g.Expect(sink.notifications).To(BeEmpty())
	g.Expect(repository.expireCalls).To(BeZero())
}

func TestRecoverStopsClaimingAfterCancellation(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	entry := outboxEntry(uuid.New(), 1)
	repository := &fakeOutboxRepository{batches: [][]models.OutboxEntry{
		{entry},
		{outboxEntry(uuid.New(), 2)},
	}}
	sink := &recordingSink{onNotify: cancel}
	listener := NewListener(repository, sink, uuid.New())

	g.Expect(listener.Recover(ctx)).To(Succeed())
	g.Expect(sink.notifications).To(HaveLen(1))
	g.Expect(repository.claims).To(HaveLen(1))
	g.Expect(repository.expireCalls).To(Equal(1))
}
