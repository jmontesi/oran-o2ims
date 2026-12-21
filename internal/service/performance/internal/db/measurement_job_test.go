/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"encoding/json"
	"errors"
	"testing"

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
	job := models.MeasurementJob{Definition: pm.MeasurementJobRequest{
		ConsumerPerformanceJobId:     new("cpu-east"),
		CollectionInterval:           300,
		ResourceScopeCriteria:        &pm.ResourceScopeCriteria{NodeClusterId: &clusterID},
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
		Extensions:                   &map[string]any{"owner": map[string]any{"region": "east", "enabled": true, "id": json.Number("9007199254740993")}},
	}}
	first, err := r.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(first.ID).ToNot(Equal(uuid.Nil))
	g.Expect(first.Version).To(Equal(int64(1)))
	g.Expect(first.State).To(Equal(pm.ACTIVE))
	g.Expect(first.Status).To(Equal(pm.RUNNING))
	g.Expect(first.Definition).To(Equal(job.Definition))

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
	second, err := r.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(second.ID).ToNot(Equal(first.ID))
	job.ID, job.Preinstalled = uuid.New(), true
	job.Definition.ResourceScopeCriteria = nil
	job.Definition.CollectionInterval = 60
	job.Definition.ConsumerPerformanceJobId = nil
	job.Definition.Extensions = nil
	preinstalled, err := r.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)
	g.Expect(preinstalled.ID).To(Equal(job.ID))
	g.Expect(preinstalled.Preinstalled).To(BeTrue())
	g.Expect(preinstalled.Version).To(Equal(int64(1)))

	for _, tc := range []struct {
		filter string
		count  int
	}{
		{"(eq,performanceMeasurementJobId," + first.ID.String() + ")", 1},
		{"(eq,consumerPerformanceJobId,cpu-east)", 2},
		{"(in,state,SUSPENDED,ACTIVE);(neq,status,FAILED)", 3},
		{"(nin,status,RUNNING,IDLE)", 0},
		{"(eq,preinstalledJob,true)", 1},
		{"(gt,collectionInterval,60);(lte,collectionInterval,300)", 2},
		{"(lt,collectionInterval,300);(gte,collectionInterval,60)", 1},
		{"(eq,resourceScopeCriteria/nodeClusterId," + clusterID.String() + ")", 2},
		{"(cont,measurementSelectionCriteria/measurementName,cpu)", 3},
		{"(ncont,measurementSelectionCriteria/measurementName,cpu,disk)", 0},
		{"(eq,extensions/owner/region,east)", 2},
		{"(eq,extensions/owner/enabled,true)", 2},
		{"(cont,extensions/owner/region,ast)", 2},
		{"(eq,extensions/owner/id,9007199254740993)", 2},
		{"(gt,extensions/owner/id,99)", 2},
		{"(lt,extensions/owner/id,10000000000000000)", 2},
	} {
		page, err := reader.ListJobs(ctx, repo.PageRequest{Filter: tc.filter})
		requireDatabaseSuccess(t, err)
		g.Expect(page.Items).To(HaveLen(tc.count), tc.filter)
		g.Expect(page.Next).To(BeEmpty())
	}

	// Interleave 101 matches with 101 nonmatches in UUID order.
	_, err = pool.Exec(ctx, `
		INSERT INTO measurement_job (id, definition, state, status)
		SELECT lpad(to_hex(n), 32, '0')::uuid, '{"collectionInterval": 300,"measurementSelectionCriteria":{}}',
			CASE WHEN n % 2 = 0 THEN 'SUSPENDED' ELSE 'ACTIVE' END,
			CASE WHEN n % 2 = 0 THEN 'IDLE' ELSE 'RUNNING' END
		FROM generate_series(1,202) AS n`)
	requireDatabaseSuccess(t, err)
	request := repo.PageRequest{Filter: "(eq,state,SUSPENDED)"}
	page, err = reader.ListJobs(ctx, request)
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(HaveLen(100))
	g.Expect(page.Next).ToNot(BeEmpty())
	for i, item := range page.Items {
		g.Expect(item.ID[15]).To(Equal(byte(2 * (i + 1))))
	}
	request.Next = page.Next
	// Resuming does not require the last row of the preceding page to exist.
	_, err = pool.Exec(ctx, "DELETE FROM measurement_job WHERE id=$1", page.Items[99].ID)
	requireDatabaseSuccess(t, err)
	page, err = reader.ListJobs(ctx, request)
	requireDatabaseSuccess(t, err)
	g.Expect(page.Items).To(HaveLen(1))
	g.Expect(page.Items[0].ID[15]).To(Equal(byte(202)))
	g.Expect(page.Next).To(BeEmpty())
}
