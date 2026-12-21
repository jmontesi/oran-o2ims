/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func testMeasurementJobs(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	// This test owns the job rows in the migration test's isolated schema.
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()
	page, err := r.ListJobs(ctx, repo.PageRequest{})
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(BeEmpty())
	g.Expect(page.Next).To(BeEmpty())

	clusterID := uuid.New()
	job := models.MeasurementJob{ID: uuid.UUID{15: 3}, Definition: pm.MeasurementJobRequest{
		ConsumerPerformanceJobId:     new("cpu-east"),
		CollectionInterval:           300,
		ResourceScopeCriteria:        &pm.ResourceScopeCriteria{NodeClusterId: &clusterID},
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
	}}
	decoder := json.NewDecoder(strings.NewReader(`{"owner":{"region":"east","enabled":true,"id":9007199254740993}}`))
	decoder.UseNumber()
	g.Expect(decoder.Decode(&job.Definition.Extensions)).ToNot(HaveOccurred())
	first, err := r.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(first.ID).To(Equal(job.ID))
	g.Expect(first.Version).To(Equal(int64(1)))
	g.Expect(first.State).To(Equal(pm.ACTIVE))
	g.Expect(first.Status).To(Equal(pm.RUNNING))
	g.Expect(first.LastActiveAt).To(BeNil())
	g.Expect(first.Definition).To(Equal(job.Definition))
	g.Expect((*first.Definition.Extensions)["owner"]).To(HaveKeyWithValue("id", json.Number("9007199254740993")))

	duplicate := *first
	duplicate.Definition.CollectionInterval = 600
	_, err = r.CreateJob(ctx, duplicate)
	var conflict *pgconn.PgError
	g.Expect(errors.As(err, &conflict)).To(BeTrue())
	g.Expect(conflict.Code).To(Equal(pgerrcode.UniqueViolation))

	// A different server connection must see the committed job.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	got, err := reader.GetJob(ctx, first.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(got).To(Equal(first))
	_, err = reader.GetJob(ctx, uuid.New())
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))

	// Consumer IDs can repeat. Catalog-supplied IDs must survive creation.
	suspended := job
	suspended.ID = uuid.UUID{15: 2}
	suspended.State, suspended.Status = pm.SUSPENDED, pm.IDLE
	stopped := time.Unix(1700000000, 123456000).UTC()
	suspended.LastActiveAt = &stopped
	second, err := r.CreateJob(ctx, suspended)
	requireDatabaseSuccess(t, err)
	g.Expect(second.ID).To(Equal(suspended.ID))
	g.Expect(second.LastActiveAt).To(HaveValue(BeTemporally("==", stopped)))
	got, err = reader.GetJob(ctx, second.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.LastActiveAt).To(HaveValue(BeTemporally("==", stopped)))
	job.ID, job.Preinstalled = uuid.UUID{15: 1}, true
	job.Definition.ResourceScopeCriteria = nil
	job.Definition.CollectionInterval = 60
	job.Definition.ConsumerPerformanceJobId = nil
	job.Definition.Extensions = nil
	preinstalled, err := r.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(preinstalled.ID).To(Equal(job.ID))
	g.Expect(preinstalled.Preinstalled).To(BeTrue())
	g.Expect(preinstalled.Version).To(Equal(int64(1)))

	// Add 98 more jobs to the three above, spanning two pages in UUID order.
	_, err = pool.Exec(ctx, `
		INSERT INTO measurement_job (id, definition, state, status)
		SELECT lpad(to_hex(n), 32, '0')::uuid, '{"collectionInterval": 300,"measurementSelectionCriteria":{}}',
			CASE WHEN n % 2 = 0 THEN 'SUSPENDED' ELSE 'ACTIVE' END,
			CASE WHEN n % 2 = 0 THEN 'IDLE' ELSE 'RUNNING' END
		FROM generate_series(4,101) AS n`)
	requireDatabaseSuccess(t, err)
	request := repo.PageRequest{}
	page, err = reader.ListJobs(ctx, request)
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(HaveLen(100))
	g.Expect(page.Items[1].LastActiveAt).To(HaveValue(BeTemporally("==", stopped)))
	g.Expect(page.Next).ToNot(BeEmpty())
	for i, item := range page.Items {
		g.Expect(item.ID).To(Equal(uuid.UUID{15: byte(i + 1)}))
	}
	request.Next = page.Next
	// Resuming does not require the last row of the preceding page to exist.
	_, err = pool.Exec(ctx, "DELETE FROM measurement_job WHERE id=$1", page.Items[99].ID)
	requireDatabaseSuccess(t, err)
	page, err = reader.ListJobs(ctx, request)
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(HaveLen(1))
	g.Expect(page.Items[0].ID).To(Equal(uuid.UUID{15: 101}))
	g.Expect(page.Next).To(BeEmpty())
}
