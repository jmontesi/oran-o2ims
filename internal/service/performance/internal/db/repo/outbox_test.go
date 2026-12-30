/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func testReport(subscriptionID uuid.UUID, notificationTime time.Time) pm.PerformanceMeasurementReport {
	return pm.PerformanceMeasurementReport{
		PerformanceSubscriptionId: subscriptionID,
		GlobalCloudId:             uuid.New(),
		NotificationTime:          notificationTime,
		JobReports:                []pm.JobReport{},
	}
}

func reportJSON(t *testing.T, report pm.PerformanceMeasurementReport) []byte {
	t.Helper()
	data, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestEnqueueReport(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)

	err := r.EnqueueReport(t.Context(), pm.PerformanceMeasurementReport{})
	g.Expect(errors.Is(err, repo.ErrInvalidReport)).To(BeTrue(), "%v", err)

	subID := uuid.New()
	report := testReport(subID, time.Now().UTC())
	pool.ExpectExec("WITH lock AS").WithArgs(subID, pgxmock.AnyArg(), repo.OutboxChannel).
		WillReturnResult(pgxmock.NewResult("SELECT", 1))
	g.Expect(r.EnqueueReport(t.Context(), report)).To(Succeed())
}

func TestPendingReports(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	firstID, secondID := uuid.New(), uuid.New()
	firstSub, secondSub := uuid.New(), uuid.New()
	first := testReport(firstSub, time.Now().UTC())
	second := testReport(secondSub, time.Now().UTC().Add(time.Minute))
	created := time.Now().UTC()
	rows := pgxmock.NewRows([]string{"id", "sequence_id", "subscription_id", "report", "created_at"}).
		AddRow(firstID, 1, firstSub, reportJSON(t, first), created).
		AddRow(secondID, 2, secondSub, reportJSON(t, second), created.Add(time.Second))
	pool.ExpectQuery("SELECT .* FROM notification_outbox ORDER BY").WillReturnRows(rows)

	entries, err := r.PendingReports(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(entries).To(HaveLen(2))
	g.Expect(entries[0].ID).To(Equal(firstID))
	g.Expect(entries[0].SequenceID).To(Equal(1))
	g.Expect(entries[0].SubscriptionID).To(Equal(firstSub))
	g.Expect(entries[0].Report.PerformanceSubscriptionId).To(Equal(firstSub))
	g.Expect(entries[0].CreatedAt).To(BeTemporally("==", created))
	g.Expect(entries[1].ID).To(Equal(secondID))
	g.Expect(entries[1].SequenceID).To(Equal(2))
}

func TestDeleteReport(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()

	pool.ExpectExec("DELETE FROM notification_outbox").WithArgs(id).
		WillReturnResult(pgxmock.NewResult("DELETE", 1))
	g.Expect(r.DeleteReport(t.Context(), id)).To(Succeed())

	pool.ExpectExec("DELETE FROM notification_outbox").WithArgs(id).
		WillReturnResult(pgxmock.NewResult("DELETE", 0))
	g.Expect(errors.Is(r.DeleteReport(t.Context(), id), svcutils.ErrNotFound)).To(BeTrue())
}

func TestInTransaction(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)

	pool.ExpectBegin()
	pool.ExpectCommit()
	g.Expect(r.InTransaction(t.Context(), func(tx repo.TransactionRepository) error {
		g.Expect(tx).ToNot(BeNil())
		return nil
	})).To(Succeed())

	sentinel := errors.New("rollback")
	pool.ExpectBegin()
	pool.ExpectRollback()
	err := r.InTransaction(t.Context(), func(repo.TransactionRepository) error { return sentinel })
	g.Expect(errors.Is(err, sentinel)).To(BeTrue(), "%v", err)
}

func TestAcknowledgeReport(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	reportID, subID := uuid.New(), uuid.New()

	entry := models.OutboxEntry{ID: reportID, SubscriptionID: subID, SequenceID: 5}
	entryRow := func() *pgxmock.Rows {
		return pgxmock.NewRows([]string{"id", "sequence_id", "subscription_id", "report", "created_at"}).
			AddRow(entry.ID, entry.SequenceID, entry.SubscriptionID, reportJSON(t, testReport(subID, time.Now().UTC())), time.Now().UTC())
	}

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM notification_outbox WHERE").WithArgs(reportID).WillReturnRows(entryRow())
	pool.ExpectExec("SELECT pg_advisory_xact_lock").WithArgs(subID.String()).
		WillReturnResult(pgxmock.NewResult("SELECT", 1))
	pool.ExpectExec("DELETE FROM notification_outbox").WithArgs(reportID).
		WillReturnResult(pgxmock.NewResult("DELETE", 1))
	pool.ExpectQuery("SELECT EXISTS").WithArgs(subID, 5).
		WillReturnRows(pgxmock.NewRows([]string{"exists"}).AddRow(false))
	pool.ExpectExec("UPDATE performance_subscription SET").WithArgs(5, subID).
		WillReturnResult(pgxmock.NewResult("UPDATE", 1))
	pool.ExpectCommit()
	g.Expect(r.AcknowledgeReport(t.Context(), reportID)).To(Succeed())

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM notification_outbox WHERE").WithArgs(reportID).WillReturnRows(entryRow())
	pool.ExpectExec("SELECT pg_advisory_xact_lock").WithArgs(subID.String()).
		WillReturnResult(pgxmock.NewResult("SELECT", 1))
	pool.ExpectExec("DELETE FROM notification_outbox").WithArgs(reportID).
		WillReturnResult(pgxmock.NewResult("DELETE", 1))
	pool.ExpectQuery("SELECT EXISTS").WithArgs(subID, 5).
		WillReturnRows(pgxmock.NewRows([]string{"exists"}).AddRow(true))
	pool.ExpectRollback()
	err := r.AcknowledgeReport(t.Context(), reportID)
	g.Expect(errors.Is(err, repo.ErrOutOfOrderAcknowledgment)).To(BeTrue(), "%v", err)

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM notification_outbox WHERE").WithArgs(reportID).
		WillReturnRows(pgxmock.NewRows([]string{"id", "sequence_id", "subscription_id", "report", "created_at"}))
	pool.ExpectRollback()
	err = r.AcknowledgeReport(t.Context(), reportID)
	g.Expect(errors.Is(err, svcutils.ErrNotFound)).To(BeTrue(), "%v", err)
}

func TestExpireReports(t *testing.T) {
	g := NewWithT(t)
	g.Expect(repo.OutboxMaxAge).To(Equal(24 * time.Hour))
	r, pool := configRepository(t)
	pool.ExpectExec("DELETE FROM notification_outbox").WithArgs(pgxmock.AnyArg()).
		WillReturnResult(pgxmock.NewResult("DELETE", 3))
	deleted, err := r.ExpireReports(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(deleted).To(Equal(int64(3)))
}

func TestClaimPendingReports(t *testing.T) {
	g := NewWithT(t)
	g.Expect(repo.OutboxClaimLease).To(Equal(5 * time.Minute))
	g.Expect(repo.OutboxClaimBatchSize).To(Equal(100))
	r, pool := configRepository(t)
	claimerID := uuid.New()
	firstID, secondID := uuid.New(), uuid.New()
	firstSub, secondSub := uuid.New(), uuid.New()
	created := time.Now().UTC()
	claimColumns := []string{
		"id", "sequence_id", "subscription_id", "report", "created_at", "claimed_by", "claim_expires_at",
	}

	// A claim locks the oldest eligible report per subscription, marks the
	// selected rows, and returns them with the database-assigned lease.
	leaseExpiry := time.Now().UTC().Add(repo.OutboxClaimLease).Truncate(time.Microsecond)
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM notification_outbox .*FOR UPDATE SKIP LOCKED").
		WithArgs(repo.OutboxMaxAge.Seconds(), 10).
		WillReturnRows(pgxmock.NewRows(claimColumns).
			AddRow(firstID, 1, firstSub, reportJSON(t, testReport(firstSub, created)), created, nil, nil).
			AddRow(secondID, 2, secondSub, reportJSON(t, testReport(secondSub, created)), created, nil, nil))
	pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").WithArgs(repo.OutboxClaimLease.Seconds()).
		WillReturnRows(pgxmock.NewRows([]string{"lease_expiry"}).AddRow(leaseExpiry))
	pool.ExpectExec("UPDATE notification_outbox SET claimed_by").
		WithArgs(claimerID, leaseExpiry, pgxmock.AnyArg()).
		WillReturnResult(pgxmock.NewResult("UPDATE", 2))
	pool.ExpectCommit()

	entries, err := r.ClaimPendingReports(t.Context(), claimerID, 10)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(entries).To(HaveLen(2))
	for _, entry := range entries {
		g.Expect(entry.ClaimedBy).ToNot(BeNil())
		g.Expect(*entry.ClaimedBy).To(Equal(claimerID))
		g.Expect(entry.ClaimExpiresAt).ToNot(BeNil())
		g.Expect(*entry.ClaimExpiresAt).To(BeTemporally("==", leaseExpiry))
	}

	// An empty claim commits without issuing an UPDATE.
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM notification_outbox .*FOR UPDATE SKIP LOCKED").
		WithArgs(repo.OutboxMaxAge.Seconds(), 10).
		WillReturnRows(pgxmock.NewRows(claimColumns))
	pool.ExpectCommit()
	entries, err = r.ClaimPendingReports(t.Context(), claimerID, 10)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(entries).To(BeEmpty())
}

func TestReleaseReportClaim(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	claimerID, reportID := uuid.New(), uuid.New()

	pool.ExpectExec("UPDATE notification_outbox SET claimed_by = NULL").
		WithArgs(reportID, claimerID).
		WillReturnResult(pgxmock.NewResult("UPDATE", 1))
	g.Expect(r.ReleaseReportClaim(t.Context(), claimerID, reportID)).To(Succeed())

	// Releasing a report that is not claimed by this claimer is a no-op.
	pool.ExpectExec("UPDATE notification_outbox SET claimed_by = NULL").
		WithArgs(reportID, claimerID).
		WillReturnResult(pgxmock.NewResult("UPDATE", 0))
	g.Expect(r.ReleaseReportClaim(t.Context(), claimerID, reportID)).To(Succeed())
}
