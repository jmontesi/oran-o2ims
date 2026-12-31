/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	migratepgx "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/oapi-codegen/nullable"
	. "github.com/onsi/gomega"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/jobretention"
	"golang.org/x/sync/errgroup"
)

// Print the driver's error message. Dumping the pgx error struct also prints its connection password.
func requireDatabaseSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err.Error())
	}
}

func TestPerformanceServiceConfigurationMigration(t *testing.T) {
	dsn := os.Getenv("PERFORMANCE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PERFORMANCE_TEST_DATABASE_URL to run the migration against a PostgreSQL test database")
	}

	g := NewWithT(t)
	ctx := t.Context()
	schema := pgx.Identifier{"performance_test_" + uuid.NewString()}.Sanitize()
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid PERFORMANCE_TEST_DATABASE_URL")
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	requireDatabaseSuccess(t, err)
	defer pool.Close()

	_, err = pool.Exec(ctx, "CREATE SCHEMA "+schema)
	requireDatabaseSuccess(t, err)
	defer func() {
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("could not remove test schema %s: %v", schema, err)
		}
	}()

	source, err := iofs.New(db.Migrations, "migrations")
	requireDatabaseSuccess(t, err)
	// Use the same isolated schema as the repository, on a dedicated migration connection.
	migrationDB := stdlib.OpenDB(*config.ConnConfig)
	defer migrationDB.Close()
	driver, err := migratepgx.WithInstance(migrationDB, &migratepgx.Config{})
	requireDatabaseSuccess(t, err)
	runner, err := migrate.NewWithInstance("iofs", source, "pgx5", driver)
	requireDatabaseSuccess(t, err)
	defer func() {
		sourceErr, dbErr := runner.Close()
		requireDatabaseSuccess(t, errors.Join(sourceErr, dbErr))
	}()
	requireDatabaseSuccess(t, runner.Up())

	repository := &repo.PerformanceRepository{Db: pool}
	initial, err := repository.GetPerformanceServiceConfiguration(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(initial.Version).To(Equal(int64(1)))
	g.Expect(initial.RetentionPeriod).To(Equal(api.DefaultRetentionPeriod))
	g.Expect(initial.Extensions).To(BeNil())

	for _, tc := range []struct{ name, statement, code string }{
		{"duplicate configuration", "INSERT INTO performance_service_configuration (retention_period) VALUES (7)", pgerrcode.UniqueViolation},
		{"another configuration ID", "UPDATE performance_service_configuration SET id = 2", pgerrcode.CheckViolation},
		{"zero days", "UPDATE performance_service_configuration SET retention_period = 0", pgerrcode.CheckViolation},
		{"missing retention", "UPDATE performance_service_configuration SET retention_period = NULL", pgerrcode.NotNullViolation},
		{"non-object extensions", "UPDATE performance_service_configuration SET extensions = '[]'::jsonb", pgerrcode.CheckViolation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			_, err := pool.Exec(ctx, tc.statement)
			var pgErr *pgconn.PgError
			g.Expect(errors.As(err, &pgErr)).To(BeTrue(), "expected a PostgreSQL error, got %v", err)
			g.Expect(pgErr.Code).To(Equal(tc.code))
		})
	}

	// This number cannot round-trip through float64.
	largeID := json.Number("9007199254740993")
	oneDay := models.PerformanceServiceConfiguration{RetentionPeriod: 1, Extensions: map[string]any{"id": largeID}}
	updated, err := repository.ReplacePerformanceServiceConfiguration(ctx, oneDay, repo.ConfigurationPreconditions{})
	requireDatabaseSuccess(t, err)
	oneDay.Version = initial.Version + 1
	g.Expect(updated).To(Equal(&oneDay))
	fortnight := 14
	retentionPatch := models.PerformanceServiceConfigurationPatch{RetentionPeriod: &fortnight}
	patched, err := repository.PatchPerformanceServiceConfiguration(ctx, retentionPatch, repo.ConfigurationPreconditions{MatchVersions: []int64{updated.Version}})
	requireDatabaseSuccess(t, err)
	g.Expect(patched.Configuration.Version).To(Equal(updated.Version + 1))
	g.Expect(patched.Configuration.RetentionPeriod).To(Equal(fortnight))
	g.Expect(patched.Configuration.Extensions).To(Equal(oneDay.Extensions))
	unchanged, err := repository.PatchPerformanceServiceConfiguration(ctx, models.PerformanceServiceConfigurationPatch{}, repo.ConfigurationPreconditions{MatchVersions: []int64{patched.Configuration.Version}})
	requireDatabaseSuccess(t, err)
	g.Expect(unchanged.Configuration).To(Equal(patched.Configuration))
	g.Expect(unchanged.Changes.IsEmpty()).To(BeTrue())
	pool.Reset() // Read the saved configuration through a new connection.
	g.Expect(runner.Up()).To(MatchError(migrate.ErrNoChange))
	current, err := repository.GetPerformanceServiceConfiguration(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(current).To(Equal(patched.Configuration))

	t.Run("stale version leaves the configuration unchanged", func(t *testing.T) {
		g := NewWithT(t)
		_, err := repository.ReplacePerformanceServiceConfiguration(ctx, oneDay, repo.ConfigurationPreconditions{MatchVersions: []int64{updated.Version}})
		g.Expect(err).To(MatchError(repo.ErrPreconditionFailed))
		for _, patch := range []models.PerformanceServiceConfigurationPatch{{RetentionPeriod: &oneDay.RetentionPeriod}, {}} {
			_, err = repository.PatchPerformanceServiceConfiguration(ctx, patch, repo.ConfigurationPreconditions{MatchVersions: []int64{updated.Version}})
			g.Expect(err).To(MatchError(repo.ErrPreconditionFailed))
		}
		saved, err := repository.GetPerformanceServiceConfiguration(ctx)
		requireDatabaseSuccess(t, err)
		g.Expect(saved).To(Equal(current))
	})

	t.Run("replace and merge extensions", func(t *testing.T) {
		g := NewWithT(t)
		replacement := models.PerformanceServiceConfiguration{
			RetentionPeriod: fortnight,
			Extensions: map[string]any{
				"nested": map[string]any{"keep": largeID, "remove": true},
				"list":   []any{"old", "values"},
			},
		}
		saved, err := repository.ReplacePerformanceServiceConfiguration(ctx, replacement, repo.ConfigurationPreconditions{MatchVersions: []int64{updated.Version, current.Version}})
		requireDatabaseSuccess(t, err)
		replacement.Version = current.Version + 1
		g.Expect(saved).To(Equal(&replacement))

		edit := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullableWithValue(map[string]any{
			"nested": map[string]any{"remove": nil, "new": true},
			"list":   []any{"replacement"},
		})}
		merged, err := repository.PatchPerformanceServiceConfiguration(ctx, edit, repo.ConfigurationPreconditions{})
		requireDatabaseSuccess(t, err)
		g.Expect(merged.Configuration.RetentionPeriod).To(Equal(fortnight))
		g.Expect(merged.Configuration.Extensions).To(Equal(models.Extensions{
			"nested": map[string]any{"keep": largeID, "new": true},
			"list":   []any{"replacement"},
		}))

		absent, err := repository.ReplacePerformanceServiceConfiguration(ctx, models.PerformanceServiceConfiguration{RetentionPeriod: fortnight}, repo.ConfigurationPreconditions{})
		requireDatabaseSuccess(t, err)
		g.Expect(absent.Extensions).To(BeNil())
		emptyMap := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullableWithValue(map[string]any{})}
		empty, err := repository.PatchPerformanceServiceConfiguration(ctx, emptyMap, repo.ConfigurationPreconditions{})
		requireDatabaseSuccess(t, err)
		g.Expect(empty.Configuration.Extensions).To(Equal(models.Extensions{}))
		clearAll := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullNullable[map[string]any]()}
		cleared, err := repository.PatchPerformanceServiceConfiguration(ctx, clearAll, repo.ConfigurationPreconditions{})
		requireDatabaseSuccess(t, err)
		g.Expect(cleared.Configuration.Extensions).To(BeNil())
	})

	t.Run("retention cleanup", func(t *testing.T) {
		testRetentionCleanup(t, pool)
	})
	t.Run("retention update during cleanup", func(t *testing.T) {
		testRetentionUpdateDuringCleanup(t, pool)
	})

	t.Run("concurrent patches preserve both keys", func(t *testing.T) {
		g := NewWithT(t)
		var writes errgroup.Group
		start := make(chan struct{})
		for _, key := range []string{"first", "second"} {
			writes.Go(func() error {
				<-start
				patch := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullableWithValue(map[string]any{key: true})}
				if _, err := repository.PatchPerformanceServiceConfiguration(ctx, patch, repo.ConfigurationPreconditions{}); err != nil {
					return fmt.Errorf("patch extension %q: %w", key, err)
				}
				return nil
			})
		}
		close(start)
		requireDatabaseSuccess(t, writes.Wait())
		config, err := repository.GetPerformanceServiceConfiguration(ctx)
		requireDatabaseSuccess(t, err)
		g.Expect(config.Extensions).To(HaveKeyWithValue("first", true))
		g.Expect(config.Extensions).To(HaveKeyWithValue("second", true))
	})

	t.Run("measurement job persistence", func(t *testing.T) {
		testMeasurementJobs(t, pool)
	})
	t.Run("preinstalled job initialization", func(t *testing.T) {
		testPreinstalledJobs(t, pool)
	})
	t.Run("job lifecycle", func(t *testing.T) {
		testJobLifecycle(t, pool)
	})
	t.Run("job patch", func(t *testing.T) {
		testJobPatch(t, pool)
	})
	t.Run("subscriptions", func(t *testing.T) {
		testSubscriptions(t, pool)
	})
	t.Run("outbox", func(t *testing.T) {
		testOutbox(t, pool)
	})
	t.Run("scheduled job transitions", func(t *testing.T) {
		testScheduledJobTransitions(t, pool)
	})
	t.Run("lifecycle cleanup", func(t *testing.T) {
		testLifecycleCleanup(t, pool)
	})
	t.Run("due transition locking", func(t *testing.T) {
		testDueTransitionLocking(t, pool)
	})

	t.Run("virtual job bookkeeping and addressed outbox", func(t *testing.T) {
		jobID, typeID, definitionID, subID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
		_, err := pool.Exec(ctx, "INSERT INTO measurement_job (id, definition, state, status) VALUES ($1,'{}','ACTIVE','RUNNING')", jobID)
		requireDatabaseSuccess(t, err)
		_, err = pool.Exec(ctx, "UPDATE measurement_job SET status = 'IDLE' WHERE id = $1", jobID)
		var stateErr *pgconn.PgError
		if !errors.As(err, &stateErr) || stateErr.Code != pgerrcode.CheckViolation {
			t.Fatalf("invalid job state was accepted: %v", err)
		}
		_, err = pool.Exec(ctx, "INSERT INTO collected_measurement (job_id, object_type_id, definition_id, time_added, is_currently_measured) VALUES ($1,$2,$3,ARRAY[now()],true)", jobID, typeID, definitionID)
		requireDatabaseSuccess(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO performance_subscription (id,definition) VALUES ($1,'{}')", subID)
		requireDatabaseSuccess(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO notification_outbox (subscription_id,report) VALUES ($1,'{}')", subID)
		requireDatabaseSuccess(t, err)
		_, err = pool.Exec(ctx, "DELETE FROM performance_subscription WHERE id=$1", subID)
		requireDatabaseSuccess(t, err)
		_, err = pool.Exec(ctx, "DELETE FROM measurement_job WHERE id=$1", jobID)
		requireDatabaseSuccess(t, err)
		var remaining int
		err = pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM collected_measurement) + (SELECT count(*) FROM notification_outbox)").Scan(&remaining)
		requireDatabaseSuccess(t, err)
		if remaining != 0 {
			t.Fatalf("found %d orphaned records", remaining)
		}
	})
	t.Run("configuration HTTP round trip", func(t *testing.T) {
		testConfigurationHTTP(t, repository)
	})
	t.Run("collected measurement history", func(t *testing.T) {
		testCollectedMeasurements(t, pool)
	})
	t.Run("job history reconciliation", func(t *testing.T) {
		testJobHistoryReconciliation(t, pool)
	})
	t.Run("job history lifecycle stale snapshot", func(t *testing.T) {
		testJobHistoryLifecycleStaleSnapshot(t, pool)
	})
	t.Run("reporter delivery", func(t *testing.T) {
		testReporterDelivery(t, pool)
	})
	t.Run("reporter recovery", func(t *testing.T) {
		testReporterRecovery(t, pool)
	})
	requireDatabaseSuccess(t, runner.Down())
	var removed bool
	err = pool.QueryRow(ctx, "SELECT to_regclass('performance_service_configuration') IS NULL").Scan(&removed)
	requireDatabaseSuccess(t, err)
	g.Expect(removed).To(BeTrue())
}

func testRetentionUpdateDuringCleanup(t *testing.T, pool *pgxpool.Pool) {
	g := NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := &repo.PerformanceRepository{Db: pool}
	_, err := r.PatchPerformanceServiceConfiguration(ctx, models.PerformanceServiceConfigurationPatch{RetentionPeriod: new(3)}, repo.ConfigurationPreconditions{})
	requireDatabaseSuccess(t, err)
	job := uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO measurement_job (id, definition, state, status, last_active_at)
		VALUES ($1, '{}', 'DEPRECATED', 'PENDING_DELETE', now() - interval '4 days')`, job)
	requireDatabaseSuccess(t, err)
	defer func() {
		_, err := pool.Exec(t.Context(), "DELETE FROM measurement_job WHERE id = $1", job)
		requireDatabaseSuccess(t, err)
	}()
	_, err = pool.Exec(ctx, `INSERT INTO collected_measurement (job_id, object_type_id, definition_id, time_added, is_currently_measured)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), ARRAY[now() - interval '5 days'], false)`, job)
	requireDatabaseSuccess(t, err)

	// Pause the DELETE after cleanup has read the three-day retention period.
	blocker, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	defer func() { _ = blocker.Rollback(t.Context()) }()
	_, err = blocker.Exec(ctx, "SELECT id FROM measurement_job WHERE id = $1 FOR UPDATE", job)
	requireDatabaseSuccess(t, err)
	worker, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	workerPID := worker.Conn().PgConn().PID()
	cleanup := jobretention.Worker{Repository: &repo.PerformanceRepository{Db: worker}}
	var group errgroup.Group
	group.Go(func() error { return cleanup.RunCleanup(ctx) })
	defer func() {
		cancel()
		_ = group.Wait()
		_ = worker.Rollback(t.Context())
	}()
	g.Eventually(func() bool {
		var waiting bool
		err := blocker.QueryRow(ctx, "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))", workerPID).Scan(&waiting)
		requireDatabaseSuccess(t, err)
		return waiting
	}, 5*time.Second).Should(BeTrue())

	// A concurrent PATCH must wait for cleanup to finish. Bound the wait in the test.
	extend := models.PerformanceServiceConfigurationPatch{RetentionPeriod: new(14)}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '100ms'"); err != nil {
			return fmt.Errorf("set lock timeout: %w", err)
		}
		writer := repo.PerformanceRepository{Db: tx}
		if _, err := writer.PatchPerformanceServiceConfiguration(ctx, extend, repo.ConfigurationPreconditions{}); err != nil {
			return fmt.Errorf("extend retention: %w", err)
		}
		return nil
	})
	requireDatabaseSuccess(t, blocker.Rollback(ctx))
	requireDatabaseSuccess(t, group.Wait())
	// Undo the first cleanup so we can test the reverse ordering on the same job.
	requireDatabaseSuccess(t, worker.Rollback(ctx))
	var lockErr *pgconn.PgError
	g.Expect(errors.As(err, &lockErr)).To(BeTrue(), "the retention update must block during the delete")
	g.Expect(lockErr.Code).To(Equal(pgerrcode.LockNotAvailable))

	// With the update committed first, the next pass must keep the job and its history.
	_, err = r.PatchPerformanceServiceConfiguration(ctx, extend, repo.ConfigurationPreconditions{})
	requireDatabaseSuccess(t, err)
	requireDatabaseSuccess(t, (&jobretention.Worker{Repository: r}).RunCleanup(ctx))
	var remaining int
	err = pool.QueryRow(ctx, "SELECT count(*) FROM collected_measurement WHERE job_id = $1", job).Scan(&remaining)
	requireDatabaseSuccess(t, err)
	g.Expect(remaining).To(Equal(1))
}

func testRetentionCleanup(t *testing.T, pool *pgxpool.Pool) {
	g := NewWithT(t)
	ctx := t.Context()
	r := &repo.PerformanceRepository{Db: pool}
	cleanup := jobretention.Worker{Repository: r}
	// Other subtests share this isolated schema and expect an empty job table.
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()
	_, err := r.ReplacePerformanceServiceConfiguration(ctx, models.PerformanceServiceConfiguration{RetentionPeriod: 7}, repo.ConfigurationPreconditions{})
	requireDatabaseSuccess(t, err)

	// Use the same transaction clock for the exact cutoff and the first cleanup.
	tx, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `
		INSERT INTO measurement_job (id, definition, state, status, preinstalled, last_active_at, suspension)
		SELECT gen_random_uuid(), jsonb_build_object('name', name), state, status, preinstalled, last_active_at, suspension
		FROM (VALUES
			-- An immediate suspension needs no requested start time.
			('expired', 'DEPRECATED', 'PENDING_DELETE', false, now() - interval '168 hours', NULL),
			-- Evaluation stopped later than the requested start time.
			('recent', 'DEPRECATED', 'PENDING_DELETE', false, now() - interval '96 hours',
				jsonb_build_object('startTime', now() - interval '10 days')),
			('missing', 'DEPRECATED', 'PENDING_DELETE', false, NULL,
				jsonb_build_object('startTime', now() - interval '10 days')),
			('active', 'ACTIVE', 'RUNNING', false, now() - interval '10 days', NULL),
			('suspended', 'SUSPENDED', 'IDLE', false, now() - interval '10 days', NULL),
			('preinstalled', 'DEPRECATED', 'PENDING_DELETE', true, now() - interval '10 days', NULL)
		) AS jobs(name, state, status, preinstalled, last_active_at, suspension)`)
	requireDatabaseSuccess(t, err)
	_, err = tx.Exec(ctx, `
		INSERT INTO collected_measurement (job_id, object_type_id, definition_id, time_added, is_currently_measured)
		SELECT id, gen_random_uuid(), gen_random_uuid(), ARRAY[now() - interval '10 days'], false
		FROM measurement_job WHERE definition->>'name' = 'expired'`)
	requireDatabaseSuccess(t, err)

	locked := &repo.PerformanceRepository{Db: tx}
	deleted, ran, err := locked.DeleteExpiredJobs(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(ran).To(BeTrue())
	g.Expect(deleted).To(Equal(int64(1)))
	requireDatabaseSuccess(t, tx.Commit(ctx))
	var history int
	requireDatabaseSuccess(t, pool.QueryRow(ctx, "SELECT count(*) FROM collected_measurement").Scan(&history))
	g.Expect(history).To(BeZero())

	requireDatabaseSuccess(t, cleanup.RunCleanup(ctx))
	_, err = r.PatchPerformanceServiceConfiguration(ctx, models.PerformanceServiceConfigurationPatch{RetentionPeriod: new(3)}, repo.ConfigurationPreconditions{})
	requireDatabaseSuccess(t, err)

	// The advisory lock lasts until the outer transaction ends.
	worker, err := pool.Begin(ctx)
	requireDatabaseSuccess(t, err)
	defer func() { _ = worker.Rollback(ctx) }()
	deleted, ran, err = (&repo.PerformanceRepository{Db: worker}).DeleteExpiredJobs(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(ran).To(BeTrue())
	g.Expect(deleted).To(Equal(int64(1)))
	// Bound the wait if a regression makes the second worker block on the lock.
	otherCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	deleted, ran, err = r.DeleteExpiredJobs(otherCtx)
	requireDatabaseSuccess(t, err)
	g.Expect(ran).To(BeFalse())
	g.Expect(deleted).To(BeZero())
	requireDatabaseSuccess(t, worker.Rollback(ctx))

	// The next pass picks up both the rolled-back job and the changed retention.
	requireDatabaseSuccess(t, cleanup.RunCleanup(ctx))
	var remaining []string
	requireDatabaseSuccess(t, pool.QueryRow(ctx, "SELECT array_agg(definition->>'name') FROM measurement_job").Scan(&remaining))
	g.Expect(remaining).To(ConsistOf("active", "suspended", "preinstalled", "missing"))

	// An uncontested pass with nothing to delete still reports that it ran.
	deleted, ran, err = r.DeleteExpiredJobs(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(ran).To(BeTrue())
	g.Expect(deleted).To(BeZero())
}
