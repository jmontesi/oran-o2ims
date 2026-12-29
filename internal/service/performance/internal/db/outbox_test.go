/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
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
}
