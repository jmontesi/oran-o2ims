/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func testSubscription(id uuid.UUID) models.PerformanceSubscription {
	jobID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	return models.PerformanceSubscription{
		ID: id,
		Definition: pm.PerformanceSubscriptionData{
			Callback:                "https://smo.example/callback",
			ReportDeliveryMechanism: pm.NOTIFICATION,
			MeasurementReportingFrequency: pm.PerformanceReportingFrequency{
				SubscriptionMode: pm.SAMPLE,
			},
			SubscriptionCriteria: pm.PerformanceSubscriptionCriteria{
				JobCriteria: &[]uuid.UUID{jobID},
			},
		},
	}
}

func subscriptionRow(id uuid.UUID, version int64, definition models.PerformanceSubscription, eventCursor int) *pgxmock.Rows {
	data, err := json.Marshal(definition.Definition)
	if err != nil {
		panic(err)
	}
	return pgxmock.NewRows([]string{"id", "version", "definition", "event_cursor"}).
		AddRow(id, version, data, eventCursor)
}

func TestCreateSubscription(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	sub := testSubscription(uuid.New())
	pool.ExpectQuery("INSERT INTO performance_subscription").
		WithArgs(pgxmock.AnyArg(), sub.ID).
		WillReturnRows(subscriptionRow(sub.ID, 1, sub, 0))
	saved, err := r.CreateSubscription(t.Context(), sub)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.ID).To(Equal(sub.ID))
	g.Expect(saved.Version).To(Equal(int64(1)))
	g.Expect(saved.EventCursor).To(BeZero())

	_, err = r.CreateSubscription(t.Context(), models.PerformanceSubscription{})
	g.Expect(err).To(MatchError(repo.ErrInvalidSubscription))

	invalid := testSubscription(uuid.New())
	invalid.Definition.SubscriptionCriteria = pm.PerformanceSubscriptionCriteria{}
	_, err = r.CreateSubscription(t.Context(), invalid)
	g.Expect(err).To(MatchError(repo.ErrInvalidSubscription))
}

func TestGetSubscription(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	sub := testSubscription(uuid.New())
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(sub.ID).
		WillReturnRows(subscriptionRow(sub.ID, 1, sub, 0))
	got, err := r.GetSubscription(t.Context(), sub.ID)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(got.ID).To(Equal(sub.ID))

	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(sub.ID).
		WillReturnRows(pgxmock.NewRows([]string{"id", "version", "definition", "event_cursor"}))
	_, err = r.GetSubscription(t.Context(), sub.ID)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))
}

func TestListSubscriptions(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	ids := make([]uuid.UUID, 101)
	rows := pgxmock.NewRows([]string{"id", "version", "definition", "event_cursor"})
	for i := range ids {
		ids[i][15] = byte(i + 1)
		sub := testSubscription(ids[i])
		data, err := json.Marshal(sub.Definition)
		g.Expect(err).ToNot(HaveOccurred())
		rows.AddRow(ids[i], int64(1), data, 0)
	}
	pool.ExpectQuery("SELECT .* FROM performance_subscription ORDER BY").WillReturnRows(rows)
	page, err := r.ListSubscriptions(t.Context(), repo.PageRequest{})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(page.Items).To(HaveLen(100))
	g.Expect(page.Next).ToNot(BeEmpty())

	next := pgxmock.NewRows([]string{"id", "version", "definition", "event_cursor"})
	sub := testSubscription(ids[100])
	data, err := json.Marshal(sub.Definition)
	g.Expect(err).ToNot(HaveOccurred())
	next.AddRow(ids[100], int64(1), data, 0)
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(ids[99]).WillReturnRows(next)
	page, err = r.ListSubscriptions(t.Context(), repo.PageRequest{Next: page.Next})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(page.Items).To(HaveLen(1))
	g.Expect(page.Items[0].ID).To(Equal(ids[100]))
	g.Expect(page.Next).To(BeEmpty())
}

func TestListSubscriptionsRejectsFilterAndInvalidMarker(t *testing.T) {
	g := NewWithT(t)
	r, _ := configRepository(t)
	_, err := r.ListSubscriptions(t.Context(), repo.PageRequest{Filter: "(eq,callback,x)"})
	g.Expect(err).To(MatchError(repo.ErrInvalidSubscriptionFilter))
	_, err = r.ListSubscriptions(t.Context(), repo.PageRequest{Next: "!!!"})
	g.Expect(err).To(MatchError(repo.ErrInvalidPageMarker))
}

func TestDeleteSubscription(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(subscriptionRow(id, 2, testSubscription(id), 0))
	pool.ExpectExec("DELETE FROM performance_subscription").WithArgs(id).
		WillReturnResult(pgxmock.NewResult("DELETE", 1))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	g.Expect(r.DeleteSubscription(t.Context(), id, 2)).To(Succeed())

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(subscriptionRow(id, 2, testSubscription(id), 0))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	err := r.DeleteSubscription(t.Context(), id, 1)
	g.Expect(errors.Is(err, repo.ErrPreconditionFailed)).To(BeTrue(), "%v", err)

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(pgxmock.NewRows([]string{"id", "version", "definition", "event_cursor"}))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	err = r.DeleteSubscription(t.Context(), id)
	g.Expect(errors.Is(err, svcutils.ErrNotFound)).To(BeTrue(), "%v", err)
}

func expectSubscriptionPatch(pool pgxmock.PgxPoolIface, id uuid.UUID, current, updated *pgxmock.Rows, written ...*pm.PerformanceSubscriptionData) {
	var definitionArg pgxmock.Argument = pgxmock.AnyArg()
	if len(written) > 0 {
		target := written[0]
		definitionArg = pgxmock.ArgumentFunc(func(v any) bool {
			definition, ok := v.(pm.PerformanceSubscriptionData)
			if ok {
				*target = definition
			}
			return ok
		})
	}
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).WillReturnRows(current)
	pool.ExpectQuery("UPDATE performance_subscription").
		WithArgs(definitionArg, pgxmock.AnyArg(), id).
		WillReturnRows(updated)
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
}

func TestUpdateSubscription(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := testSubscription(id)
	updatedDef := current.Definition
	updatedDef.Callback = "https://smo.example/new-callback"
	updated := models.PerformanceSubscription{ID: id, Version: 3, Definition: updatedDef, EventCursor: 7}
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(subscriptionRow(id, 2, current, 7))
	pool.ExpectQuery("UPDATE performance_subscription").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), id).
		WillReturnRows(subscriptionRow(id, 3, updated, 7))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	saved, err := r.UpdateSubscription(t.Context(), models.PerformanceSubscription{
		ID: id, Definition: updatedDef, EventCursor: 99,
	}, 2)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(3)))
	g.Expect(saved.EventCursor).To(Equal(7), "the delivery cursor is not writable through updates")
	g.Expect(saved.Definition.Callback).To(Equal("https://smo.example/new-callback"))

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(subscriptionRow(id, 2, current, 7))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	_, err = r.UpdateSubscription(t.Context(), models.PerformanceSubscription{ID: id, Definition: updatedDef}, 1)
	g.Expect(errors.Is(err, repo.ErrPreconditionFailed)).To(BeTrue(), "%v", err)

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(pgxmock.NewRows([]string{"id", "version", "definition", "event_cursor"}))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	_, err = r.UpdateSubscription(t.Context(), models.PerformanceSubscription{ID: id, Definition: updatedDef})
	g.Expect(errors.Is(err, svcutils.ErrNotFound)).To(BeTrue(), "%v", err)

	invalid := testSubscription(id)
	invalid.Definition.SubscriptionCriteria = pm.PerformanceSubscriptionCriteria{}
	_, err = r.UpdateSubscription(t.Context(), invalid)
	g.Expect(err).To(MatchError(repo.ErrInvalidSubscription))
}

func TestPatchSubscription(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := testSubscription(id)
	current.Definition.Extensions = &map[string]any{"site": map[string]any{"name": "east", "rack": "A"}}
	current.EventCursor = 7
	merged := current.Definition
	merged.Extensions = &map[string]any{"site": map[string]any{"name": "east", "rack": "B"}}
	merged.MeasurementReportingFrequency.ReportInterval = new(60)
	updated := models.PerformanceSubscription{ID: id, Version: 2, Definition: merged, EventCursor: 7}
	var written pm.PerformanceSubscriptionData
	expectSubscriptionPatch(pool, id, subscriptionRow(id, 1, current, 7), subscriptionRow(id, 2, updated, 7), &written)

	saved, err := r.PatchSubscription(t.Context(), id,
		json.RawMessage(`{"extensions":{"site":{"rack":"B"}},"measurementReportingFrequency":{"reportInterval":60}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	g.Expect(saved.EventCursor).To(Equal(7))
	g.Expect(written.MeasurementReportingFrequency.ReportInterval).To(HaveValue(Equal(60)))
	g.Expect((*written.Extensions)["site"]).To(Equal(map[string]any{"name": "east", "rack": "B"}))

	// A no-op patch preserves the version.
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(subscriptionRow(id, 2, updated, 7))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	saved, err = r.PatchSubscription(t.Context(), id, json.RawMessage(`{}`), 2)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))

	// Unknown and internal fields are rejected before any database call.
	for _, patch := range []string{
		`{"eventCursor":99}`,
		`{"id":"11111111-1111-1111-1111-111111111111"}`,
		`{"subscriptionCriteria":{"unknown":[]}}`,
		`{"measurementReportingFrequency":{"unknown":1}}`,
	} {
		_, err = r.PatchSubscription(t.Context(), id, json.RawMessage(patch), 2)
		g.Expect(errors.Is(err, repo.ErrInvalidSubscriptionPatch)).To(BeTrue(), "%v", err)
	}

	// A required field set to null is rejected without a partial write.
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM performance_subscription").WithArgs(id).
		WillReturnRows(subscriptionRow(id, 2, updated, 7))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
	_, err = r.PatchSubscription(t.Context(), id, json.RawMessage(`{"callback":null}`), 2)
	g.Expect(errors.Is(err, repo.ErrInvalidSubscription)).To(BeTrue(), "%v", err)
}

func TestAdvanceSubscriptionCursor(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectExec("UPDATE performance_subscription SET").WithArgs(5, id).
		WillReturnResult(pgxmock.NewResult("UPDATE", 1))
	g.Expect(r.AdvanceSubscriptionCursor(t.Context(), id, 5)).To(Succeed())

	pool.ExpectExec("UPDATE performance_subscription SET").WithArgs(5, id).
		WillReturnResult(pgxmock.NewResult("UPDATE", 0))
	g.Expect(r.AdvanceSubscriptionCursor(t.Context(), id, 5)).To(MatchError(svcutils.ErrNotFound))
}
