/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func testPreinstalledJobs(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}

	_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
	requireDatabaseSuccess(t, err)
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	firstID, secondID := uuid.New(), uuid.New()
	firstDefinition := pm.MeasurementJobRequest{
		CollectionInterval:           300,
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
	}
	secondDefinition := pm.MeasurementJobRequest{
		CollectionInterval:           600,
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "memoryUtilization"},
	}
	jobs := []models.MeasurementJob{
		{
			ID:           firstID,
			Version:      9,
			Definition:   firstDefinition,
			State:        pm.SUSPENDED,
			Status:       pm.IDLE,
			Preinstalled: false,
			Suspension:   &pm.MeasurementJobSuspendRequest{},
			LastActiveAt: new(time.Time),
		},
		{
			ID:           secondID,
			Definition:   secondDefinition,
			State:        pm.DEPRECATED,
			Status:       pm.PENDINGDELETE,
			Preinstalled: false,
			Suspension:   &pm.MeasurementJobSuspendRequest{},
			LastActiveAt: new(time.Time),
		},
	}

	requireDatabaseSuccess(t, r.InitializePreinstalledJobs(ctx, jobs))
	for _, expected := range []struct {
		id         uuid.UUID
		definition pm.MeasurementJobRequest
	}{
		{id: firstID, definition: firstDefinition},
		{id: secondID, definition: secondDefinition},
	} {
		job, err := r.GetJob(ctx, expected.id)
		requireDatabaseSuccess(t, err)
		g.Expect(job.Version).To(Equal(int64(1)))
		g.Expect(job.State).To(Equal(pm.ACTIVE))
		g.Expect(job.Status).To(Equal(pm.RUNNING))
		g.Expect(job.Preinstalled).To(BeTrue())
		g.Expect(job.Definition).To(Equal(expected.definition))
		g.Expect(job.Suspension).To(BeNil())
		g.Expect(job.LastActiveAt).To(BeNil())
	}

	// History must survive reinitialization.
	_, err = pool.Exec(ctx, `INSERT INTO collected_measurement
		(job_id, object_type_id, definition_id, time_added, is_currently_measured)
		VALUES ($1, $2, $3, ARRAY[CURRENT_TIMESTAMP], true)`, firstID, uuid.New(), uuid.New())
	requireDatabaseSuccess(t, err)

	changed := []models.MeasurementJob{
		{
			ID: firstID,
			Definition: pm.MeasurementJobRequest{
				CollectionInterval:           60,
				MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "changed"},
			},
			State:        pm.SUSPENDED,
			Status:       pm.IDLE,
			Preinstalled: false,
			Suspension:   &pm.MeasurementJobSuspendRequest{},
			LastActiveAt: new(time.Time),
		},
		{
			ID: secondID,
			Definition: pm.MeasurementJobRequest{
				CollectionInterval:           60,
				MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "changed"},
			},
			Suspension:   &pm.MeasurementJobSuspendRequest{},
			LastActiveAt: new(time.Time),
		},
	}
	requireDatabaseSuccess(t, r.InitializePreinstalledJobs(ctx, changed))
	for _, expected := range []struct {
		id         uuid.UUID
		definition pm.MeasurementJobRequest
	}{
		{id: firstID, definition: firstDefinition},
		{id: secondID, definition: secondDefinition},
	} {
		job, err := r.GetJob(ctx, expected.id)
		requireDatabaseSuccess(t, err)
		g.Expect(job.Version).To(Equal(int64(1)))
		g.Expect(job.State).To(Equal(pm.ACTIVE))
		g.Expect(job.Status).To(Equal(pm.RUNNING))
		g.Expect(job.Preinstalled).To(BeTrue())
		g.Expect(job.Definition).To(Equal(expected.definition))
		g.Expect(job.Suspension).To(BeNil())
		g.Expect(job.LastActiveAt).To(BeNil())
	}
	var history int
	requireDatabaseSuccess(t, pool.QueryRow(ctx,
		"SELECT COUNT(*) FROM collected_measurement WHERE job_id = $1", firstID).Scan(&history))
	g.Expect(history).To(Equal(1))

	// A consumer-created job with a conflicting ID must not be overwritten.
	consumerID := uuid.New()
	consumerDefinition := pm.MeasurementJobRequest{
		CollectionInterval:           111,
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "consumer"},
	}
	_, err = r.CreateJob(ctx, models.MeasurementJob{ID: consumerID, Definition: consumerDefinition})
	requireDatabaseSuccess(t, err)
	requireDatabaseSuccess(t, r.InitializePreinstalledJobs(ctx, []models.MeasurementJob{{
		ID: consumerID,
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           999,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "replacement"},
		},
		Preinstalled: true,
	}}))
	consumer, err := r.GetJob(ctx, consumerID)
	requireDatabaseSuccess(t, err)
	g.Expect(consumer.Definition).To(Equal(consumerDefinition))
	g.Expect(consumer.Preinstalled).To(BeFalse())
	g.Expect(consumer.Version).To(Equal(int64(1)))

	page, err := r.ListJobs(ctx, repo.PageRequest{})
	requireDatabaseSuccess(t, err)
	counts := map[uuid.UUID]int{}
	for _, job := range page.Items {
		counts[job.ID]++
	}
	g.Expect(counts[firstID]).To(Equal(1))
	g.Expect(counts[secondID]).To(Equal(1))
	g.Expect(counts[consumerID]).To(Equal(1))

	// A fresh connection sees the committed jobs and can initialize again.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	requireDatabaseSuccess(t, reader.InitializePreinstalledJobs(ctx, jobs))
	_, err = reader.GetJob(ctx, firstID)
	requireDatabaseSuccess(t, err)

	// Concurrent initializers are idempotent.
	concurrentJobs := []models.MeasurementJob{
		{ID: uuid.New(), Definition: firstDefinition},
		{ID: uuid.New(), Definition: secondDefinition},
	}
	reversed := []models.MeasurementJob{concurrentJobs[1], concurrentJobs[0]}
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := range 2 {
		batch := concurrentJobs
		if i == 1 {
			batch = reversed
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- r.InitializePreinstalledJobs(ctx, batch)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		requireDatabaseSuccess(t, err)
	}
	for _, job := range concurrentJobs {
		stored, err := r.GetJob(ctx, job.ID)
		requireDatabaseSuccess(t, err)
		g.Expect(stored.Preinstalled).To(BeTrue())
	}
}
