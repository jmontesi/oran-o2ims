/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func integrationSubscription(id uuid.UUID, callback string) models.PerformanceSubscription {
	jobID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	interval, heartbeat := 60, 120
	suppress := true
	return models.PerformanceSubscription{
		ID: id,
		Definition: pm.PerformanceSubscriptionData{
			Callback:                callback,
			ReportDeliveryMechanism: pm.NOTIFICATION,
			MeasurementReportingFrequency: pm.PerformanceReportingFrequency{
				SubscriptionMode:  pm.SAMPLE,
				ReportInterval:    &interval,
				SuppressRedundant: &suppress,
				HeartbeatInterval: &heartbeat,
			},
			SubscriptionCriteria: pm.PerformanceSubscriptionCriteria{
				JobCriteria: &[]uuid.UUID{jobID},
			},
			Extensions: &map[string]any{
				"site": map[string]any{"name": "east", "rack": "A"},
				"id":   json.Number("9007199254740993"),
			},
		},
	}
}

func testSubscriptions(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM performance_subscription")
		requireDatabaseSuccess(t, err)
	}()

	first := integrationSubscription(uuid.New(), "https://smo.example/first")
	second := integrationSubscription(uuid.New(), "https://smo.example/second")
	createdFirst, err := r.CreateSubscription(ctx, first)
	requireDatabaseSuccess(t, err)
	createdSecond, err := r.CreateSubscription(ctx, second)
	requireDatabaseSuccess(t, err)
	g.Expect(createdFirst.Version).To(Equal(int64(1)))
	g.Expect(createdFirst.EventCursor).To(BeZero())

	// A second connection sees the saved definition and large extension number.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	got, err := reader.GetSubscription(ctx, first.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.Definition.Callback).To(Equal("https://smo.example/first"))
	g.Expect(got.Definition.MeasurementReportingFrequency.ReportInterval).To(HaveValue(Equal(60)))
	g.Expect((*got.Definition.Extensions)["id"]).To(Equal(json.Number("9007199254740993")))

	// Pages are ascending UUIDs with no duplicates.
	allIDs := []uuid.UUID{first.ID, second.ID}
	for range 101 {
		id := uuid.New()
		allIDs = append(allIDs, id)
		_, err := r.CreateSubscription(ctx, integrationSubscription(id, "https://smo.example/paged"))
		requireDatabaseSuccess(t, err)
	}
	slices.SortFunc(allIDs, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	page, err := r.ListSubscriptions(ctx, repo.PageRequest{})
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(HaveLen(100))
	g.Expect(page.Next).ToNot(BeEmpty())
	seen := map[uuid.UUID]bool{}
	for _, item := range page.Items {
		seen[item.ID] = true
	}
	page, err = r.ListSubscriptions(ctx, repo.PageRequest{Next: page.Next})
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(HaveLen(3))
	g.Expect(page.Next).To(BeEmpty())
	for _, item := range page.Items {
		g.Expect(seen[item.ID]).To(BeFalse(), "duplicate across pages")
		seen[item.ID] = true
	}
	g.Expect(seen).To(HaveLen(len(allIDs)))
	for _, id := range allIDs {
		g.Expect(seen[id]).To(BeTrue(), "missing subscription %s", id)
	}

	// Patch merges nested criteria, frequency and extensions and keeps the cursor.
	requireDatabaseSuccess(t, r.AdvanceSubscriptionCursor(ctx, first.ID, 5))
	patched, err := r.PatchSubscription(ctx, first.ID, json.RawMessage(
		`{"measurementReportingFrequency":{"reportInterval":30},"extensions":{"site":{"rack":"B"}}}`), createdFirst.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(patched.Version).To(Equal(int64(2)))
	g.Expect(patched.EventCursor).To(Equal(5))
	g.Expect(*patched.Definition.MeasurementReportingFrequency.ReportInterval).To(Equal(30))
	g.Expect(patched.Definition.MeasurementReportingFrequency.SubscriptionMode).To(Equal(pm.SAMPLE))
	site := (*patched.Definition.Extensions)["site"].(map[string]any)
	g.Expect(site).To(Equal(map[string]any{"name": "east", "rack": "B"}))

	// A late acknowledgment cannot move the cursor backward or change config.
	requireDatabaseSuccess(t, r.AdvanceSubscriptionCursor(ctx, first.ID, 3))
	got, err = r.GetSubscription(ctx, first.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.EventCursor).To(Equal(5))
	g.Expect(got.Version).To(Equal(int64(2)))
	requireDatabaseSuccess(t, r.AdvanceSubscriptionCursor(ctx, first.ID, 8))

	// A full update replaces the definition, increments the version and keeps
	// the delivery cursor even if the caller supplies another value.
	updatedDef := got.Definition
	updatedDef.Callback = "https://smo.example/updated"
	updatedDef.Extensions = nil
	updated, err := r.UpdateSubscription(ctx, models.PerformanceSubscription{
		ID: first.ID, Definition: updatedDef, EventCursor: 99,
	}, got.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(updated.Version).To(Equal(int64(3)))
	g.Expect(updated.EventCursor).To(Equal(8))
	g.Expect(updated.Definition.Callback).To(Equal("https://smo.example/updated"))
	g.Expect(updated.Definition.Extensions).To(BeNil())

	// Stale writes are rejected.
	_, err = r.PatchSubscription(ctx, first.ID, json.RawMessage(`{"callback":"https://stale.example"}`), 1)
	g.Expect(errors.Is(err, repo.ErrPreconditionFailed)).To(BeTrue(), "%v", err)
	_, err = r.UpdateSubscription(ctx, models.PerformanceSubscription{ID: first.ID, Definition: updatedDef}, 1)
	g.Expect(errors.Is(err, repo.ErrPreconditionFailed)).To(BeTrue(), "%v", err)
	g.Expect(r.DeleteSubscription(ctx, first.ID, 1)).To(MatchError(repo.ErrPreconditionFailed))

	// Deleting one subscription removes only its own queued reports.
	_, err = pool.Exec(ctx, "INSERT INTO notification_outbox (subscription_id, report) VALUES ($1, '{}'), ($2, '{}')",
		first.ID, second.ID)
	requireDatabaseSuccess(t, err)
	requireDatabaseSuccess(t, r.DeleteSubscription(ctx, second.ID, createdSecond.Version))
	var remaining int
	requireDatabaseSuccess(t, pool.QueryRow(ctx, "SELECT count(*) FROM notification_outbox WHERE subscription_id = $1", second.ID).Scan(&remaining))
	g.Expect(remaining).To(BeZero())
	requireDatabaseSuccess(t, pool.QueryRow(ctx, "SELECT count(*) FROM notification_outbox WHERE subscription_id = $1", first.ID).Scan(&remaining))
	g.Expect(remaining).To(Equal(1))
	_, err = r.GetSubscription(ctx, second.ID)
	g.Expect(errors.Is(err, svcutils.ErrNotFound)).To(BeTrue(), "%v", err)
	_, err = r.GetSubscription(ctx, first.ID)
	g.Expect(err).ToNot(HaveOccurred())
}
