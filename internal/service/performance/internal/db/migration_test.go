/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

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
	requireDatabaseSuccess(t, runner.Down())
	var removed bool
	err = pool.QueryRow(ctx, "SELECT to_regclass('performance_service_configuration') IS NULL").Scan(&removed)
	requireDatabaseSuccess(t, err)
	g.Expect(removed).To(BeTrue())
}
