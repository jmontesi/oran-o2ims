/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	perflistener "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/listener"
	notifierprovider "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/notifier_provider"
)

func outboxReport(subscriptionID uuid.UUID, notificationTime time.Time) pm.PerformanceMeasurementReport {
	return pm.PerformanceMeasurementReport{
		PerformanceSubscriptionId: subscriptionID,
		GlobalCloudId:             uuid.New(),
		NotificationTime:          notificationTime,
		JobReports:                []pm.JobReport{},
	}
}

func testOutbox(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM performance_subscription")
		requireDatabaseSuccess(t, err)
	}()

	firstSub := integrationSubscription(uuid.New(), "https://smo.example/outbox-first")
	secondSub := integrationSubscription(uuid.New(), "https://smo.example/outbox-second")
	_, err := r.CreateSubscription(ctx, firstSub)
	requireDatabaseSuccess(t, err)
	_, err = r.CreateSubscription(ctx, secondSub)
	requireDatabaseSuccess(t, err)

	firstTime := time.Now().UTC().Truncate(time.Second)
	secondTime := firstTime.Add(time.Minute)
	thirdTime := secondTime.Add(time.Minute)
	firstReport := outboxReport(firstSub.ID, firstTime)
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, firstReport))
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(secondSub.ID, secondTime)))
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(firstSub.ID, thirdTime)))

	// The foreign key rejects reports addressed to an unknown subscription.
	err = r.EnqueueReport(ctx, outboxReport(uuid.New(), firstTime))
	g.Expect(err).To(HaveOccurred())

	entries, err := r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(entries).To(HaveLen(3))
	g.Expect(entries[0].SequenceID).To(BeNumerically("<", entries[1].SequenceID))
	g.Expect(entries[1].SequenceID).To(BeNumerically("<", entries[2].SequenceID))
	g.Expect(entries[0].SubscriptionID).To(Equal(firstSub.ID))
	g.Expect(entries[0].Report.PerformanceSubscriptionId).To(Equal(firstSub.ID))
	g.Expect(entries[0].Report.GlobalCloudId).To(Equal(firstReport.GlobalCloudId))
	g.Expect(entries[0].Report.NotificationTime).To(BeTemporally("==", firstTime))
	g.Expect(entries[1].SubscriptionID).To(Equal(secondSub.ID))
	g.Expect(entries[2].SubscriptionID).To(Equal(firstSub.ID))
	firstID, secondID, thirdID := entries[0].ID, entries[1].ID, entries[2].ID

	// A second connection sees the same pending report IDs and payloads.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	reread, err := reader.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(reread).To(HaveLen(3))
	g.Expect(reread[0].ID).To(Equal(firstID))

	// A later report cannot skip an earlier pending report for the same
	// subscription, but another subscription is independent.
	err = r.AcknowledgeReport(ctx, thirdID)
	g.Expect(errors.Is(err, repo.ErrOutOfOrderAcknowledgment)).To(BeTrue(), "%v", err)
	first, err := r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(first.EventCursor).To(BeZero())
	entries, err = r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(entries).To(HaveLen(3))

	requireDatabaseSuccess(t, r.AcknowledgeReport(ctx, firstID))
	first, err = r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(first.EventCursor).To(Equal(entries[0].SequenceID))
	requireDatabaseSuccess(t, r.AcknowledgeReport(ctx, secondID))
	second, err := r.GetSubscription(ctx, secondSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(second.EventCursor).To(Equal(entries[1].SequenceID))
	requireDatabaseSuccess(t, r.AcknowledgeReport(ctx, thirdID))
	first, err = r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(first.EventCursor).To(Equal(entries[2].SequenceID))

	// Repeating an acknowledgment is harmless and does not move the cursor.
	err = r.AcknowledgeReport(ctx, thirdID)
	g.Expect(errors.Is(err, svcutils.ErrNotFound)).To(BeTrue(), "%v", err)
	afterRepeat, err := r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(afterRepeat.EventCursor).To(Equal(first.EventCursor))

	// A rollback restores both the report and the cursor.
	fourthTime := thirdTime.Add(time.Minute)
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(firstSub.ID, fourthTime)))
	entries, err = r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	fourthID := entries[len(entries)-1].ID
	sentinel := errors.New("rollback")
	err = r.InTransaction(ctx, func(tx repo.TransactionRepository) error {
		if err := tx.AcknowledgeReport(ctx, fourthID); err != nil {
			return fmt.Errorf("acknowledge in transaction: %w", err)
		}
		return sentinel
	})
	g.Expect(errors.Is(err, sentinel)).To(BeTrue(), "%v", err)
	entries, err = r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(entries).To(HaveLen(1))
	g.Expect(entries[0].ID).To(Equal(fourthID))
	afterRollback, err := r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(afterRollback.EventCursor).To(Equal(first.EventCursor))

	// Expiry removes old reports without advancing the cursor.
	_, err = pool.Exec(ctx, "UPDATE notification_outbox SET created_at = $1 WHERE id = $2",
		time.Now().UTC().Add(-25*time.Hour), fourthID)
	requireDatabaseSuccess(t, err)
	deleted, err := r.ExpireReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(deleted).To(Equal(int64(1)))
	entries, err = r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(entries).To(BeEmpty())
	afterExpiry, err := r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(afterExpiry.EventCursor).To(Equal(first.EventCursor))

	// Explicit deletion remains available for abandoned reports.
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(secondSub.ID, fourthTime)))
	entries, err = r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(entries).To(HaveLen(1))
	requireDatabaseSuccess(t, r.DeleteReport(ctx, entries[0].ID))
	g.Expect(errors.Is(r.DeleteReport(ctx, entries[0].ID), svcutils.ErrNotFound)).To(BeTrue())

	// Lease claims return only the oldest pending report per subscription.
	claimerA, claimerB := uuid.New(), uuid.New()
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(firstSub.ID, fourthTime.Add(time.Minute))))
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(firstSub.ID, fourthTime.Add(2*time.Minute))))
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(secondSub.ID, fourthTime.Add(3*time.Minute))))

	pending, err := r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(pending).To(HaveLen(3))
	a1ID, a2ID, b1ID := pending[0].ID, pending[1].ID, pending[2].ID
	g.Expect(pending[0].SubscriptionID).To(Equal(firstSub.ID))
	g.Expect(pending[1].SubscriptionID).To(Equal(firstSub.ID))
	g.Expect(pending[2].SubscriptionID).To(Equal(secondSub.ID))

	claimed, err := r.ClaimPendingReports(ctx, claimerA, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(HaveLen(2))
	g.Expect(claimed[0].ID).To(Equal(a1ID))
	g.Expect(claimed[1].ID).To(Equal(b1ID))
	claimedSubscriptions := map[uuid.UUID]bool{}
	for _, entry := range claimed {
		g.Expect(entry.ClaimedBy).ToNot(BeNil())
		g.Expect(*entry.ClaimedBy).To(Equal(claimerA))
		g.Expect(entry.ClaimExpiresAt).ToNot(BeNil())
		g.Expect(*entry.ClaimExpiresAt).To(BeTemporally(">", time.Now().UTC()))
		g.Expect(claimedSubscriptions[entry.SubscriptionID]).To(BeFalse(),
			"claim batch contains two reports for subscription %s", entry.SubscriptionID)
		claimedSubscriptions[entry.SubscriptionID] = true
	}

	// A competing claimer cannot take a live claim or skip to a later report.
	claimed, err = r.ClaimPendingReports(ctx, claimerB, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(BeEmpty())

	// Release only clears the claim for the matching claimer and report.
	requireDatabaseSuccess(t, r.ReleaseReportClaim(ctx, claimerB, a1ID))
	claimed, err = r.ClaimPendingReports(ctx, claimerB, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(BeEmpty())

	requireDatabaseSuccess(t, r.ReleaseReportClaim(ctx, claimerA, a1ID))
	claimed, err = r.ClaimPendingReports(ctx, claimerB, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(HaveLen(1))
	g.Expect(claimed[0].ID).To(Equal(a1ID))

	// An expired lease can be taken over by another claimer.
	_, err = pool.Exec(ctx, "UPDATE notification_outbox SET claim_expires_at = $1 WHERE id = $2",
		time.Now().UTC().Add(-time.Minute), a1ID)
	requireDatabaseSuccess(t, err)
	claimed, err = r.ClaimPendingReports(ctx, claimerA, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(HaveLen(1))
	g.Expect(claimed[0].ID).To(Equal(a1ID))

	// Acknowledging the oldest report makes the next one claimable.
	requireDatabaseSuccess(t, r.AcknowledgeReport(ctx, a1ID))
	claimed, err = r.ClaimPendingReports(ctx, claimerB, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(HaveLen(1))
	g.Expect(claimed[0].ID).To(Equal(a2ID))

	// Expiry skips an actively claimed report and removes it after the lease
	// expires, without advancing the cursor.
	_, err = pool.Exec(ctx, "DELETE FROM notification_outbox")
	requireDatabaseSuccess(t, err)
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, outboxReport(firstSub.ID, fourthTime.Add(4*time.Minute))))
	pending, err = r.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(pending).To(HaveLen(1))
	expiryID := pending[0].ID
	claimed, err = r.ClaimPendingReports(ctx, claimerA, 10)
	requireDatabaseSuccess(t, err)
	g.Expect(claimed).To(HaveLen(1))
	_, err = pool.Exec(ctx, "UPDATE notification_outbox SET created_at = $1 WHERE id = $2",
		time.Now().UTC().Add(-25*time.Hour), expiryID)
	requireDatabaseSuccess(t, err)
	beforeClaimExpiry, err := r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	deleted, err = r.ExpireReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(deleted).To(Equal(int64(0)))
	_, err = pool.Exec(ctx, "UPDATE notification_outbox SET claim_expires_at = $1 WHERE id = $2",
		time.Now().UTC().Add(-time.Minute), expiryID)
	requireDatabaseSuccess(t, err)
	deleted, err = r.ExpireReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(deleted).To(Equal(int64(1)))
	afterClaimExpiry, err := r.GetSubscription(ctx, firstSub.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(afterClaimExpiry.EventCursor).To(Equal(beforeClaimExpiry.EventCursor))

	// Enqueue and acknowledgment serialize on the same per-subscription lock.
	lockTx, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	locked := &repo.PerformanceRepository{Db: lockTx}
	requireDatabaseSuccess(t, locked.LockSubscriptionReports(ctx, firstSub.ID))
	otherTx, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	var acquired bool
	requireDatabaseSuccess(t, otherTx.QueryRow(ctx,
		"SELECT pg_try_advisory_xact_lock(hashtextextended($1::text, 0))", firstSub.ID.String()).Scan(&acquired))
	g.Expect(acquired).To(BeFalse())
	requireDatabaseSuccess(t, lockTx.Rollback(ctx))
	requireDatabaseSuccess(t, otherTx.QueryRow(ctx,
		"SELECT pg_try_advisory_xact_lock(hashtextextended($1::text, 0))", firstSub.ID.String()).Scan(&acquired))
	g.Expect(acquired).To(BeTrue())
	requireDatabaseSuccess(t, otherTx.Rollback(ctx))

	// Enqueue emits its notification only when the surrounding transaction
	// commits. A rolled-back enqueue must leave listeners silent.
	listener, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, listener.Close(ctx)) }()
	_, err = listener.Exec(ctx, "LISTEN "+repo.OutboxChannel)
	requireDatabaseSuccess(t, err)

	notifyReport := outboxReport(firstSub.ID, thirdTime.Add(time.Minute))
	tx, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	transactional := &repo.PerformanceRepository{Db: tx}
	requireDatabaseSuccess(t, transactional.EnqueueReport(ctx, notifyReport))
	requireDatabaseSuccess(t, tx.Rollback(ctx))

	rollbackCtx, cancelRollbackWait := context.WithTimeout(ctx, time.Second)
	defer cancelRollbackWait()
	notification, err := listener.WaitForNotification(rollbackCtx)
	g.Expect(err).To(HaveOccurred())
	g.Expect(notification).To(BeNil())

	// Without an explicit transaction the enqueue commits on its own and the
	// notification arrives with the inserted report ID as its payload.
	requireDatabaseSuccess(t, r.EnqueueReport(ctx, notifyReport))
	commitCtx, cancelCommitWait := context.WithTimeout(ctx, 5*time.Second)
	defer cancelCommitWait()
	notification, err = listener.WaitForNotification(commitCtx)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(notification).ToNot(BeNil())
	g.Expect(notification.Channel).To(Equal(repo.OutboxChannel))
	g.Expect(notification.Payload).ToNot(BeEmpty())

	t.Run("recovery", func(t *testing.T) {
		testOutboxRecovery(t, pool)
	})
}

type recoverySink struct {
	mu            sync.Mutex
	notifications []notifier.Notification
	onNotify      func(notifier.Notification)
}

func (s *recoverySink) Notify(_ context.Context, notification *notifier.Notification) {
	s.mu.Lock()
	s.notifications = append(s.notifications, *notification)
	s.mu.Unlock()
	if s.onNotify != nil {
		s.onNotify(*notification)
	}
}

func (s *recoverySink) snapshot() []notifier.Notification {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]notifier.Notification(nil), s.notifications...)
}

// countingOutboxRepository delegates to the real repository while counting
// claim scans so a test can prove cancellation stops further claims.
type countingOutboxRepository struct {
	*repo.PerformanceRepository
	claimCalls int
}

func (c *countingOutboxRepository) ClaimPendingReports(
	ctx context.Context, claimerID uuid.UUID, limit int,
) ([]models.OutboxEntry, error) {
	c.claimCalls++
	entries, err := c.PerformanceRepository.ClaimPendingReports(ctx, claimerID, limit)
	if err != nil {
		return nil, fmt.Errorf("claim pending reports: %w", err)
	}
	return entries, nil
}

func resetRecoveryTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	_, err := pool.Exec(ctx, "DELETE FROM notification_outbox")
	requireDatabaseSuccess(t, err)
	_, err = pool.Exec(ctx, "DELETE FROM performance_subscription")
	requireDatabaseSuccess(t, err)
}

func createRecoverySubscription(
	t *testing.T, r *repo.PerformanceRepository, callback string,
) models.PerformanceSubscription {
	t.Helper()
	subscription := integrationSubscription(uuid.New(), callback)
	_, err := r.CreateSubscription(t.Context(), subscription)
	requireDatabaseSuccess(t, err)
	return subscription
}

func enqueueRecoveryReport(
	t *testing.T, r *repo.PerformanceRepository, subscriptionID uuid.UUID, notificationTime time.Time,
) pm.PerformanceMeasurementReport {
	t.Helper()
	report := outboxReport(subscriptionID, notificationTime)
	requireDatabaseSuccess(t, r.EnqueueReport(t.Context(), report))
	return report
}

func testOutboxRecovery(t *testing.T, pool *pgxpool.Pool) {
	r := &repo.PerformanceRepository{Db: pool}
	notificationTime := time.Now().UTC().Truncate(time.Second)

	t.Run("delivers reports enqueued while no listener is running", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		first := createRecoverySubscription(t, r, "https://smo.example/recovery-first")
		second := createRecoverySubscription(t, r, "https://smo.example/recovery-second")
		firstReport := enqueueRecoveryReport(t, r, first.ID, notificationTime)
		secondReport := enqueueRecoveryReport(t, r, second.ID, notificationTime.Add(time.Minute))

		sink := &recoverySink{}
		listener := perflistener.NewListener(r, sink, uuid.New())
		g.Expect(listener.Recover(t.Context())).To(Succeed())

		notifications := sink.snapshot()
		g.Expect(notifications).To(HaveLen(2))
		g.Expect(notifications[0].Payload).To(Equal(firstReport))
		g.Expect(notifications[1].Payload).To(Equal(secondReport))
	})

	t.Run("recover twice does not duplicate notifications", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		subscription := createRecoverySubscription(t, r, "https://smo.example/recovery-repeat")
		report := enqueueRecoveryReport(t, r, subscription.ID, notificationTime)

		sink := &recoverySink{}
		listener := perflistener.NewListener(r, sink, uuid.New())
		g.Expect(listener.Recover(t.Context())).To(Succeed())
		g.Expect(listener.Recover(t.Context())).To(Succeed())

		notifications := sink.snapshot()
		g.Expect(notifications).To(HaveLen(1))
		g.Expect(notifications[0].Payload).To(Equal(report))
	})

	t.Run("competing listeners deliver each report once", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		first := createRecoverySubscription(t, r, "https://smo.example/recovery-replica-first")
		second := createRecoverySubscription(t, r, "https://smo.example/recovery-replica-second")
		enqueueRecoveryReport(t, r, first.ID, notificationTime)
		enqueueRecoveryReport(t, r, second.ID, notificationTime.Add(time.Minute))

		firstSink := &recoverySink{}
		secondSink := &recoverySink{}
		firstListener := perflistener.NewListener(r, firstSink, uuid.New())
		secondListener := perflistener.NewListener(r, secondSink, uuid.New())

		errs := make(chan error, 2)
		go func() { errs <- firstListener.Recover(t.Context()) }()
		go func() { errs <- secondListener.Recover(t.Context()) }()
		g.Expect(<-errs).To(Succeed())
		g.Expect(<-errs).To(Succeed())

		delivered := append(firstSink.snapshot(), secondSink.snapshot()...)
		g.Expect(delivered).To(HaveLen(2))
		deliveredIDs := []uuid.UUID{delivered[0].NotificationID, delivered[1].NotificationID}
		g.Expect(deliveredIDs).To(ConsistOf(
			notificationIDForSubscription(t, r, first.ID),
			notificationIDForSubscription(t, r, second.ID),
		))
	})

	t.Run("released claim can be recovered by another listener", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		subscription := createRecoverySubscription(t, r, "https://smo.example/recovery-release")
		enqueueRecoveryReport(t, r, subscription.ID, notificationTime)

		firstClaimer, secondClaimer := uuid.New(), uuid.New()
		firstSink := &recoverySink{}
		secondSink := &recoverySink{}
		firstListener := perflistener.NewListener(r, firstSink, firstClaimer)
		secondListener := perflistener.NewListener(r, secondSink, secondClaimer)

		g.Expect(firstListener.Recover(t.Context())).To(Succeed())
		firstNotifications := firstSink.snapshot()
		g.Expect(firstNotifications).To(HaveLen(1))
		reportID := firstNotifications[0].NotificationID

		// A live claim is invisible to the competing listener.
		g.Expect(secondListener.Recover(t.Context())).To(Succeed())
		g.Expect(secondSink.snapshot()).To(BeEmpty())

		requireDatabaseSuccess(t, r.ReleaseReportClaim(t.Context(), firstClaimer, reportID))
		g.Expect(secondListener.Recover(t.Context())).To(Succeed())
		secondNotifications := secondSink.snapshot()
		g.Expect(secondNotifications).To(HaveLen(1))
		g.Expect(secondNotifications[0].NotificationID).To(Equal(reportID))
	})

	t.Run("expired report is deleted without advancing the cursor", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		subscription := createRecoverySubscription(t, r, "https://smo.example/recovery-expiry")
		enqueueRecoveryReport(t, r, subscription.ID, notificationTime)
		_, err := pool.Exec(t.Context(),
			"UPDATE notification_outbox SET created_at = $1 WHERE subscription_id = $2",
			time.Now().UTC().Add(-25*time.Hour), subscription.ID)
		requireDatabaseSuccess(t, err)
		before, err := r.GetSubscription(t.Context(), subscription.ID)
		requireDatabaseSuccess(t, err)

		deleted, err := r.ExpireReports(t.Context())
		requireDatabaseSuccess(t, err)
		g.Expect(deleted).To(Equal(int64(1)))

		after, err := r.GetSubscription(t.Context(), subscription.ID)
		requireDatabaseSuccess(t, err)
		g.Expect(after.EventCursor).To(Equal(before.EventCursor))
		pending, err := r.PendingReports(t.Context())
		requireDatabaseSuccess(t, err)
		g.Expect(pending).To(BeEmpty())

		sink := &recoverySink{}
		listener := perflistener.NewListener(r, sink, uuid.New())
		g.Expect(listener.Recover(t.Context())).To(Succeed())
		g.Expect(sink.snapshot()).To(BeEmpty())
	})

	t.Run("recovery expires stale reports before delivery", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		subscription := createRecoverySubscription(t, r, "https://smo.example/recovery-stale")
		enqueueRecoveryReport(t, r, subscription.ID, notificationTime)
		_, err := pool.Exec(t.Context(),
			"UPDATE notification_outbox SET created_at = $1 WHERE subscription_id = $2",
			time.Now().UTC().Add(-25*time.Hour), subscription.ID)
		requireDatabaseSuccess(t, err)
		before, err := r.GetSubscription(t.Context(), subscription.ID)
		requireDatabaseSuccess(t, err)

		sink := &recoverySink{}
		listener := perflistener.NewListener(r, sink, uuid.New())
		g.Expect(listener.Recover(t.Context())).To(Succeed())

		g.Expect(sink.snapshot()).To(BeEmpty())
		pending, err := r.PendingReports(t.Context())
		requireDatabaseSuccess(t, err)
		g.Expect(pending).To(BeEmpty())
		after, err := r.GetSubscription(t.Context(), subscription.ID)
		requireDatabaseSuccess(t, err)
		g.Expect(after.EventCursor).To(Equal(before.EventCursor))
	})

	t.Run("notifier startup claim skips stale reports", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		subscription := createRecoverySubscription(t, r, "https://smo.example/recovery-stale-startup")
		enqueueRecoveryReport(t, r, subscription.ID, notificationTime)
		_, err := pool.Exec(t.Context(),
			"UPDATE notification_outbox SET created_at = $1 WHERE subscription_id = $2",
			time.Now().UTC().Add(-25*time.Hour), subscription.ID)
		requireDatabaseSuccess(t, err)

		provider := notifierprovider.NewNotificationProvider(r, uuid.New())
		notifications, err := provider.GetNotifications(t.Context())
		requireDatabaseSuccess(t, err)
		g.Expect(notifications).To(BeEmpty())

		pending, err := r.PendingReports(t.Context())
		requireDatabaseSuccess(t, err)
		g.Expect(pending).To(HaveLen(1))
		deleted, err := r.ExpireReports(t.Context())
		requireDatabaseSuccess(t, err)
		g.Expect(deleted).To(Equal(int64(1)))
	})

	t.Run("cancellation during recovery stops further claims", func(t *testing.T) {
		g := NewWithT(t)
		resetRecoveryTables(t, pool)
		first := createRecoverySubscription(t, r, "https://smo.example/recovery-cancel-first")
		second := createRecoverySubscription(t, r, "https://smo.example/recovery-cancel-second")
		enqueueRecoveryReport(t, r, first.ID, notificationTime)
		enqueueRecoveryReport(t, r, second.ID, notificationTime.Add(time.Minute))

		ctx, cancel := context.WithCancel(t.Context())
		counting := &countingOutboxRepository{PerformanceRepository: r}
		sink := &recoverySink{onNotify: func(notifier.Notification) { cancel() }}
		listener := perflistener.NewListener(counting, sink, uuid.New())
		g.Expect(listener.Recover(ctx)).To(Succeed())

		g.Expect(sink.snapshot()).To(HaveLen(1))
		g.Expect(counting.claimCalls).To(Equal(1))
	})
}

func notificationIDForSubscription(
	t *testing.T, r *repo.PerformanceRepository, subscriptionID uuid.UUID,
) uuid.UUID {
	t.Helper()
	entries, err := r.PendingReports(t.Context())
	requireDatabaseSuccess(t, err)
	for _, entry := range entries {
		if entry.SubscriptionID == subscriptionID {
			return entry.ID
		}
	}
	t.Fatalf("no pending report for subscription %s", subscriptionID)
	return uuid.Nil
}
