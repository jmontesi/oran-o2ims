/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"
	"golang.org/x/sync/errgroup"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func testCollectedMeasurements(t *testing.T, pool *pgxpool.Pool) {
	g := NewWithT(t)
	ctx := t.Context()
	r := &repo.PerformanceRepository{Db: pool}
	// Other subtests share this isolated schema and expect an empty job table.
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()
	job, otherJob := uuid.New(), uuid.New()
	_, err := pool.Exec(ctx, `INSERT INTO measurement_job (id, definition, state, status)
		VALUES ($1,'{}','ACTIVE','RUNNING'), ($2,'{}','ACTIVE','RUNNING')`, job, otherJob)
	requireDatabaseSuccess(t, err)

	object, definition := uuid.UUID{15: 1}, uuid.UUID{15: 2}
	change := func(active bool, at time.Time) models.CollectedMeasurement {
		m := models.CollectedMeasurement{JobID: job, CollectedMeasurement: pm.CollectedMeasurement{
			ObjectTypeId: object, PerformanceMeasurementDefinitionId: definition, IsCurrentlyMeasured: active,
		}}
		if active {
			m.TimeAdded = &[]time.Time{at}
		} else {
			m.TimeDeleted = &[]time.Time{at}
		}
		return m
	}
	saveTwice := func(m models.CollectedMeasurement) {
		t.Helper()
		var group errgroup.Group
		for range 2 {
			group.Go(func() error { return r.SaveCollectedMeasurement(ctx, m) })
		}
		requireDatabaseSuccess(t, group.Wait())
	}

	added, removed, restored := time.Unix(100, 0), time.Unix(200, 0), time.Unix(300, 0)
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, change(false, added)))
	history, err := r.ListCollectedMeasurements(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(BeEmpty())

	// Change just one part of the key for each unrelated measurement.
	other := change(true, added)
	other.JobID = otherJob
	otherType := change(true, added)
	otherType.ObjectTypeId = uuid.UUID{15: 3}
	otherDefinition := change(true, added)
	otherDefinition.PerformanceMeasurementDefinitionId = uuid.UUID{15: 4}
	for _, m := range []models.CollectedMeasurement{other, otherType, otherDefinition} {
		requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, m))
	}
	other.TimeDeleted = &[]time.Time{}
	otherType.TimeDeleted = &[]time.Time{}
	otherDefinition.TimeDeleted = &[]time.Time{}

	saveTwice(change(true, added))
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, change(true, added.Add(time.Second))))
	saveTwice(change(false, removed))
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, change(true, added)))
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, change(true, removed)))
	history, err = r.ListCollectedMeasurements(ctx, job)
	requireDatabaseSuccess(t, err)
	expected := change(false, removed)
	expected.TimeAdded = &[]time.Time{added}
	g.Expect(history).To(Equal([]models.CollectedMeasurement{expected, otherDefinition, otherType}))

	saveTwice(change(true, restored))
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, change(false, removed)))
	history, err = r.ListCollectedMeasurements(ctx, job)
	requireDatabaseSuccess(t, err)
	expected.IsCurrentlyMeasured = true
	expected.TimeAdded = &[]time.Time{added, restored}
	g.Expect(history).To(Equal([]models.CollectedMeasurement{expected, otherDefinition, otherType}))

	tx, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	transactional := &repo.PerformanceRepository{Db: tx}
	err = transactional.SaveCollectedMeasurement(ctx, change(false, restored.Add(time.Minute)))
	requireDatabaseSuccess(t, tx.Rollback(ctx))
	requireDatabaseSuccess(t, err)

	stopped := restored.Add(2 * time.Minute)
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, change(false, stopped)))
	_, err = pool.Exec(ctx, "UPDATE measurement_job SET state='DEPRECATED', status='PENDING_DELETE' WHERE id=$1", job)
	requireDatabaseSuccess(t, err)

	// A new connection must see the complete committed history after deprecation.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	history, err = reader.ListCollectedMeasurements(ctx, job)
	requireDatabaseSuccess(t, err)
	expected.IsCurrentlyMeasured = false
	expected.TimeDeleted = &[]time.Time{removed, stopped}
	g.Expect(history).To(Equal([]models.CollectedMeasurement{expected, otherDefinition, otherType}))

	_, err = pool.Exec(ctx, "DELETE FROM measurement_job WHERE id=$1", job)
	requireDatabaseSuccess(t, err)
	history, err = reader.ListCollectedMeasurements(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(BeEmpty())
	history, err = reader.ListCollectedMeasurements(ctx, otherJob)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(Equal([]models.CollectedMeasurement{other}))
}
