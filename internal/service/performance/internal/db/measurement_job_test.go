/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"context"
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
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/jobretention"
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

func lifecycleTestJob(id uuid.UUID, preinstalled bool) models.MeasurementJob {
	return models.MeasurementJob{
		ID: id,
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           300,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
		},
		Preinstalled: preinstalled,
	}
}

func testJobLifecycle(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	id := uuid.New()
	created, err := r.CreateJob(ctx, lifecycleTestJob(id, false))
	requireDatabaseSuccess(t, err)
	g.Expect(created.Version).To(Equal(int64(1)))

	suspended, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: id, Definition: created.Definition, State: pm.SUSPENDED, Status: pm.IDLE,
	}, created.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(suspended.State).To(Equal(pm.SUSPENDED))
	g.Expect(suspended.Status).To(Equal(pm.IDLE))
	g.Expect(suspended.Version).To(Equal(int64(2)))
	g.Expect(suspended.LastActiveAt).ToNot(BeNil())
	g.Expect(*suspended.LastActiveAt).To(BeTemporally("~", time.Now(), 5*time.Second))
	firstStop := *suspended.LastActiveAt

	resumed, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: id, Definition: created.Definition, State: pm.ACTIVE, Status: pm.RUNNING,
	}, suspended.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(resumed.State).To(Equal(pm.ACTIVE))
	g.Expect(resumed.Status).To(Equal(pm.RUNNING))
	g.Expect(resumed.Suspension).To(BeNil())
	g.Expect(resumed.LastActiveAt).To(BeNil())
	g.Expect(resumed.Version).To(Equal(int64(3)))

	resuspended, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: id, Definition: created.Definition, State: pm.SUSPENDED, Status: pm.IDLE,
	}, resumed.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(resuspended.Version).To(Equal(int64(4)))
	g.Expect(resuspended.LastActiveAt).ToNot(BeNil())
	g.Expect(*resuspended.LastActiveAt).To(BeTemporally(">=", firstStop))

	// A result computed from the pre-suspension version must not reactivate it.
	_, err = r.UpdateJob(ctx, models.MeasurementJob{
		ID: id, Definition: created.Definition, State: pm.ACTIVE, Status: pm.DEGRADED,
	}, resumed.Version)
	g.Expect(err).To(MatchError(repo.ErrPreconditionFailed))
	current, err := r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(current.State).To(Equal(pm.SUSPENDED))
	g.Expect(current.Status).To(Equal(pm.IDLE))
	g.Expect(current.LastActiveAt).To(HaveValue(BeTemporally("==", *resuspended.LastActiveAt)))

	preID := uuid.New()
	preinstalled, err := r.CreateJob(ctx, lifecycleTestJob(preID, true))
	requireDatabaseSuccess(t, err)
	updated, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: preID, Definition: preinstalled.Definition, State: pm.ACTIVE, Status: pm.DEGRADED, Preinstalled: true,
	}, preinstalled.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(updated.Status).To(Equal(pm.DEGRADED))
	_, err = r.UpdateJob(ctx, models.MeasurementJob{
		ID: preID, Definition: preinstalled.Definition, State: pm.SUSPENDED, Status: pm.IDLE, Preinstalled: true,
	}, updated.Version)
	g.Expect(err).To(MatchError(repo.ErrPreinstalledJob))
}

func testScheduledJobTransitions(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	id := uuid.New()
	created, err := r.CreateJob(ctx, lifecycleTestJob(id, false))
	requireDatabaseSuccess(t, err)
	start := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	end := start.Add(time.Hour)
	window := &pm.MeasurementJobSuspendRequest{StartTime: &start, EndTime: &end}
	scheduled, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: id, Definition: created.Definition, State: pm.ACTIVE, Status: pm.RUNNING, Suspension: window,
	}, created.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(scheduled.State).To(Equal(pm.ACTIVE))
	g.Expect(scheduled.LastActiveAt).To(BeNil())
	g.Expect(scheduled.Suspension).ToNot(BeNil())

	// A second connection sees the saved window.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	got, err := reader.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.Suspension).ToNot(BeNil())
	g.Expect(got.Suspension.StartTime).To(HaveValue(BeTemporally("==", start)))
	g.Expect(got.Suspension.EndTime).To(HaveValue(BeTemporally("==", end)))

	// Move the start into the past; the worker applies the actual stop time.
	_, err = pool.Exec(ctx, `UPDATE measurement_job SET suspension = jsonb_set(suspension, '{startTime}', to_jsonb($2::timestamptz)) WHERE id = $1`,
		id, time.Now().Add(-time.Hour))
	requireDatabaseSuccess(t, err)
	count, err := r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(Equal(1))
	got, err = r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.SUSPENDED))
	g.Expect(got.Status).To(Equal(pm.IDLE))
	g.Expect(got.LastActiveAt).ToNot(BeNil())
	g.Expect(*got.LastActiveAt).To(BeTemporally("~", time.Now(), 5*time.Second))

	// Move the end into the past; the worker resumes and clears the stop time.
	_, err = pool.Exec(ctx, `UPDATE measurement_job SET suspension = jsonb_set(suspension, '{endTime}', to_jsonb($2::timestamptz)) WHERE id = $1`,
		id, time.Now().Add(-time.Minute))
	requireDatabaseSuccess(t, err)
	count, err = r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(Equal(1))
	got, err = r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.ACTIVE))
	g.Expect(got.Status).To(Equal(pm.RUNNING))
	g.Expect(got.Suspension).To(BeNil())
	g.Expect(got.LastActiveAt).To(BeNil())
	var suspensionIsNull bool
	requireDatabaseSuccess(t, pool.QueryRow(ctx, "SELECT suspension IS NULL FROM measurement_job WHERE id = $1", id).Scan(&suspensionIsNull))
	g.Expect(suspensionIsNull).To(BeTrue(), "resume must store SQL NULL, not JSONB null")

	// A window that fully passed while the job stayed active is not replayed.
	missedID := uuid.New()
	missed, err := r.CreateJob(ctx, lifecycleTestJob(missedID, false))
	requireDatabaseSuccess(t, err)
	pastStart := time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Microsecond)
	pastEnd := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
	_, err = r.UpdateJob(ctx, models.MeasurementJob{
		ID: missedID, Definition: missed.Definition, State: pm.ACTIVE, Status: pm.RUNNING,
		Suspension: &pm.MeasurementJobSuspendRequest{StartTime: &pastStart, EndTime: &pastEnd},
	}, missed.Version)
	requireDatabaseSuccess(t, err)
	count, err = r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(BeZero())
	got, err = r.GetJob(ctx, missedID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.ACTIVE))
	g.Expect(got.LastActiveAt).To(BeNil())

	// An end-only window means "suspend now until end" and resumes at end.
	endOnlyID := uuid.New()
	endOnlyJob, err := r.CreateJob(ctx, lifecycleTestJob(endOnlyID, false))
	requireDatabaseSuccess(t, err)
	future := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	endOnly, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: endOnlyID, Definition: endOnlyJob.Definition, State: pm.SUSPENDED, Status: pm.IDLE,
		Suspension: &pm.MeasurementJobSuspendRequest{EndTime: &future},
	}, endOnlyJob.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(endOnly.State).To(Equal(pm.SUSPENDED))
	g.Expect(endOnly.Suspension.EndTime).To(HaveValue(BeTemporally("==", future)))
	g.Expect(endOnly.LastActiveAt).ToNot(BeNil())
	_, err = pool.Exec(ctx, `UPDATE measurement_job SET suspension = jsonb_set(suspension, '{endTime}', to_jsonb($2::timestamptz)) WHERE id = $1`,
		endOnlyID, time.Now().Add(-time.Minute))
	requireDatabaseSuccess(t, err)
	count, err = r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(Equal(1))
	got, err = r.GetJob(ctx, endOnlyID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.ACTIVE))
	g.Expect(got.Suspension).To(BeNil())
	g.Expect(got.LastActiveAt).To(BeNil())

	// An ACTIVE job with only an end time is not auto-suspended.
	activeEndOnlyID := uuid.New()
	activeEndOnly, err := r.CreateJob(ctx, lifecycleTestJob(activeEndOnlyID, false))
	requireDatabaseSuccess(t, err)
	_, err = r.UpdateJob(ctx, models.MeasurementJob{
		ID: activeEndOnlyID, Definition: activeEndOnly.Definition, State: pm.ACTIVE, Status: pm.RUNNING,
		Suspension: &pm.MeasurementJobSuspendRequest{EndTime: &pastEnd},
	}, activeEndOnly.Version)
	requireDatabaseSuccess(t, err)
	count, err = r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(BeZero())
	got, err = r.GetJob(ctx, activeEndOnlyID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.ACTIVE))
	g.Expect(got.LastActiveAt).To(BeNil())

	// A malformed stored window is skipped, not replayed.
	malformedID := uuid.New()
	malformed, err := r.CreateJob(ctx, lifecycleTestJob(malformedID, false))
	requireDatabaseSuccess(t, err)
	_, err = pool.Exec(ctx, `
		UPDATE measurement_job
		SET state = 'SUSPENDED', status = 'IDLE',
			suspension = jsonb_build_object('startTime', to_jsonb($2::timestamptz), 'endTime', to_jsonb($3::timestamptz))
		WHERE id = $1`, malformedID, time.Now().Add(-time.Hour), time.Now().Add(-2*time.Hour))
	requireDatabaseSuccess(t, err)
	count, err = r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(BeZero())
	got, err = r.GetJob(ctx, malformedID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.SUSPENDED))
	g.Expect(got.Version).To(Equal(malformed.Version))
}

func testDueTransitionLocking(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	id := uuid.New()
	created, err := r.CreateJob(ctx, lifecycleTestJob(id, false))
	requireDatabaseSuccess(t, err)
	_, err = pool.Exec(ctx, `UPDATE measurement_job SET suspension = jsonb_build_object('startTime', to_jsonb($2::timestamptz)) WHERE id = $1`,
		id, time.Now().Add(-time.Minute))
	requireDatabaseSuccess(t, err)

	// Hold the row lock in one connection. A competing pass must skip it
	// without blocking rather than wait for the lock.
	tx, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	var locked uuid.UUID
	requireDatabaseSuccess(t, tx.QueryRow(ctx, "SELECT id FROM measurement_job WHERE id = $1 FOR UPDATE", id).Scan(&locked))
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	lockCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	count, err := (&repo.PerformanceRepository{Db: conn}).ApplyDueJobTransitions(lockCtx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(BeZero())
	requireDatabaseSuccess(t, tx.Rollback(ctx))

	// Once released, the next pass applies the transition.
	count, err = (&repo.PerformanceRepository{Db: conn}).ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(Equal(1))
	got, err := r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.SUSPENDED))
	g.Expect(got.Version).To(Equal(created.Version + 1))

	// A start-only window stays suspended on later passes.
	count, err = r.ApplyDueJobTransitions(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(count).To(BeZero())
	got, err = r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.State).To(Equal(pm.SUSPENDED))
	g.Expect(got.Status).To(Equal(pm.IDLE))
	g.Expect(got.Version).To(Equal(created.Version + 1))
}

func testLifecycleCleanup(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	cleanup := jobretention.Worker{Repository: r}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()
	_, err := r.ReplacePerformanceServiceConfiguration(ctx,
		models.PerformanceServiceConfiguration{RetentionPeriod: 7}, repo.ConfigurationPreconditions{})
	requireDatabaseSuccess(t, err)

	newJob := func() *models.MeasurementJob {
		job, err := r.CreateJob(ctx, lifecycleTestJob(uuid.New(), false))
		requireDatabaseSuccess(t, err)
		return job
	}
	suspend := func(job *models.MeasurementJob) *models.MeasurementJob {
		saved, err := r.UpdateJob(ctx, models.MeasurementJob{
			ID: job.ID, Definition: job.Definition, State: pm.SUSPENDED, Status: pm.IDLE,
		}, job.Version)
		requireDatabaseSuccess(t, err)
		return saved
	}
	deprecate := func(job *models.MeasurementJob) *models.MeasurementJob {
		saved, err := r.UpdateJob(ctx, models.MeasurementJob{
			ID: job.ID, Definition: job.Definition, State: pm.DEPRECATED, Status: pm.PENDINGDELETE,
		}, job.Version)
		requireDatabaseSuccess(t, err)
		return saved
	}
	backdate := func(id uuid.UUID) {
		_, err := pool.Exec(ctx, "UPDATE measurement_job SET last_active_at = now() - interval '10 days' WHERE id = $1", id)
		requireDatabaseSuccess(t, err)
	}

	// A long suspension is purged on the first pass after deprecation.
	longJob := suspend(newJob())
	backdate(longJob.ID)
	deprecate(longJob)
	requireDatabaseSuccess(t, cleanup.RunCleanup(ctx))
	_, err = r.GetJob(ctx, longJob.ID)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))

	// A requested start in the past does not backdate the actual stop.
	delayed := newJob()
	start := time.Now().Add(-10 * 24 * time.Hour).UTC().Truncate(time.Microsecond)
	scheduled, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: delayed.ID, Definition: delayed.Definition, State: pm.ACTIVE, Status: pm.RUNNING,
		Suspension: &pm.MeasurementJobSuspendRequest{StartTime: &start},
	}, delayed.Version)
	requireDatabaseSuccess(t, err)
	delayed = suspend(scheduled)
	deprecate(delayed)
	requireDatabaseSuccess(t, cleanup.RunCleanup(ctx))
	kept, err := r.GetJob(ctx, delayed.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(kept.LastActiveAt).ToNot(BeNil())
	g.Expect(*kept.LastActiveAt).To(BeTemporally("~", time.Now(), 5*time.Second))

	// A second suspension uses its own stop time, not the first one.
	cycle := suspend(newJob())
	backdate(cycle.ID)
	resumed, err := r.UpdateJob(ctx, models.MeasurementJob{
		ID: cycle.ID, Definition: cycle.Definition, State: pm.ACTIVE, Status: pm.RUNNING,
	}, cycle.Version)
	requireDatabaseSuccess(t, err)
	cycle = suspend(resumed)
	deprecate(cycle)
	requireDatabaseSuccess(t, cleanup.RunCleanup(ctx))
	kept, err = r.GetJob(ctx, cycle.ID)
	requireDatabaseSuccess(t, err)
	g.Expect(kept.LastActiveAt).ToNot(BeNil())
	g.Expect(*kept.LastActiveAt).To(BeTemporally("~", time.Now(), 5*time.Second))

	// A job that never produced samples is still purged from its stop time.
	unsampled := suspend(newJob())
	backdate(unsampled.ID)
	deprecate(unsampled)
	requireDatabaseSuccess(t, cleanup.RunCleanup(ctx))
	_, err = r.GetJob(ctx, unsampled.ID)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))
}

func testJobPatch(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	id := uuid.New()
	job := lifecycleTestJob(id, false)
	job.Definition.Extensions = &map[string]any{
		"site": map[string]any{"name": "east", "rack": "A"},
		"id":   json.Number("9007199254740993"),
	}
	created, err := r.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)

	saved, err := r.PatchJob(ctx, id, json.RawMessage(`{"extensions":{"site":{"rack":"B"}}}`), created.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(saved.Version).To(Equal(int64(2)))
	site := (*saved.Definition.Extensions)["site"].(map[string]any)
	g.Expect(site).To(Equal(map[string]any{"name": "east", "rack": "B"}))
	g.Expect((*saved.Definition.Extensions)["id"]).To(Equal(json.Number("9007199254740993")))

	// A second connection sees the merged definition and exact large number.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	got, err := reader.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.Version).To(Equal(int64(2)))
	site = (*got.Definition.Extensions)["site"].(map[string]any)
	g.Expect(site).To(Equal(map[string]any{"name": "east", "rack": "B"}))
	g.Expect((*got.Definition.Extensions)["id"]).To(Equal(json.Number("9007199254740993")))

	// A large number supplied by the patch itself survives the round trip.
	saved, err = r.PatchJob(ctx, id, json.RawMessage(`{"extensions":{"newId":9007199254740995}}`), saved.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(saved.Version).To(Equal(int64(3)))
	g.Expect((*saved.Definition.Extensions)["newId"]).To(Equal(json.Number("9007199254740995")))
	got, err = reader.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect((*got.Definition.Extensions)["newId"]).To(Equal(json.Number("9007199254740995")))

	// Null removes one nested key and leaves its sibling alone.
	saved, err = r.PatchJob(ctx, id, json.RawMessage(`{"extensions":{"site":{"name":null}}}`), saved.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(saved.Version).To(Equal(int64(4)))
	site = (*saved.Definition.Extensions)["site"].(map[string]any)
	g.Expect(site).To(Equal(map[string]any{"rack": "B"}))

	// A patch that changes nothing preserves the version.
	saved, err = r.PatchJob(ctx, id, json.RawMessage(`{}`), saved.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(saved.Version).To(Equal(int64(4)))

	// Removing extensions clears the key rather than leaving an empty object.
	saved, err = r.PatchJob(ctx, id, json.RawMessage(`{"extensions":null}`), saved.Version)
	requireDatabaseSuccess(t, err)
	g.Expect(saved.Version).To(Equal(int64(5)))
	g.Expect(saved.Definition.Extensions).To(BeNil())
	var extensionsAbsent bool
	requireDatabaseSuccess(t, pool.QueryRow(ctx,
		"SELECT definition->'extensions' IS NULL FROM measurement_job WHERE id = $1", id).Scan(&extensionsAbsent))
	g.Expect(extensionsAbsent).To(BeTrue())

	// A stale writer cannot overwrite the newer definition.
	_, err = r.PatchJob(ctx, id, json.RawMessage(`{"collectionInterval":600}`), 1)
	g.Expect(errors.Is(err, repo.ErrPreconditionFailed)).To(BeTrue(), "%v", err)
	got, err = r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.Version).To(Equal(int64(5)))
	g.Expect(got.Definition.CollectionInterval).To(Equal(300))

	// An invalid definition is rejected without a partial write.
	_, err = r.PatchJob(ctx, id, json.RawMessage(`{"collectionInterval":0}`), saved.Version)
	g.Expect(errors.Is(err, repo.ErrInvalidJobDefinition)).To(BeTrue(), "%v", err)
	got, err = r.GetJob(ctx, id)
	requireDatabaseSuccess(t, err)
	g.Expect(got.Version).To(Equal(int64(5)))
	g.Expect(got.Definition.CollectionInterval).To(Equal(300))

	preID := uuid.New()
	preinstalled, err := r.CreateJob(ctx, lifecycleTestJob(preID, true))
	requireDatabaseSuccess(t, err)
	_, err = r.PatchJob(ctx, preID, json.RawMessage(`{"collectionInterval":600}`), preinstalled.Version)
	g.Expect(errors.Is(err, repo.ErrPreinstalledJob)).To(BeTrue(), "%v", err)

	// Two connections patch the same version; one wins and one is stale.
	raceID := uuid.New()
	raceJob, err := r.CreateJob(ctx, lifecycleTestJob(raceID, false))
	requireDatabaseSuccess(t, err)
	conn1, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn1.Close(ctx)) }()
	conn2, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn2.Close(ctx)) }()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, conn := range []*pgx.Conn{conn1, conn2} {
		go func() {
			<-start
			_, err := (&repo.PerformanceRepository{Db: conn}).PatchJob(ctx, raceID,
				json.RawMessage(`{"collectionInterval":600}`), raceJob.Version)
			results <- err
		}()
	}
	close(start)
	succeeded, stale := 0, 0
	for range 2 {
		switch err := <-results; {
		case err == nil:
			succeeded++
		case errors.Is(err, repo.ErrPreconditionFailed):
			stale++
		default:
			t.Fatalf("unexpected patch error: %v", err)
		}
	}
	g.Expect(succeeded).To(Equal(1))
	g.Expect(stale).To(Equal(1))
	got, err = r.GetJob(ctx, raceID)
	requireDatabaseSuccess(t, err)
	g.Expect(got.Version).To(Equal(raceJob.Version + 1))
	g.Expect(got.Definition.CollectionInterval).To(Equal(600))
}
