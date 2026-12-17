/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/oapi-codegen/nullable"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

const (
	getConfigQuery    = "SELECT .* FROM performance_service_configuration"
	updateConfigQuery = "UPDATE performance_service_configuration SET"
)

var configColumns = []string{"retention_period", "extensions", "version"}

func configRepository(t *testing.T) (*repo.PerformanceRepository, pgxmock.PgxPoolIface) {
	t.Helper()
	g := NewWithT(t)
	pool, err := pgxmock.NewPool()
	g.Expect(err).ToNot(HaveOccurred())
	t.Cleanup(func() {
		defer pool.Close()
		g.Expect(pool.ExpectationsWereMet()).ToNot(HaveOccurred())
	})
	return &repo.PerformanceRepository{Db: pool}, pool
}

func TestGetPerformanceServiceConfiguration(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	rows := pool.NewRowsWithColumnDefinition(
		pgconn.FieldDescription{Name: "retention_period"},
		pgconn.FieldDescription{Name: "extensions", DataTypeOID: pgtype.JSONBOID},
		pgconn.FieldDescription{Name: "version"},
	)
	pool.ExpectQuery(getConfigQuery).WillReturnRows(rows.AddRow(7, []byte(`{"id":9007199254740993}`), int64(1)))
	configuration, err := r.GetPerformanceServiceConfiguration(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(configuration.Version).To(Equal(int64(1)))
	g.Expect(configuration.RetentionPeriod).To(Equal(7))
	g.Expect(configuration.Extensions).To(HaveKeyWithValue("id", json.Number("9007199254740993")))

	pool.ExpectQuery(getConfigQuery).
		WillReturnRows(pool.NewRows(configColumns))
	_, err = r.GetPerformanceServiceConfiguration(t.Context())
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))

	dbErr := errors.New("database unavailable")
	pool.ExpectQuery(getConfigQuery).WillReturnError(dbErr)
	_, err = r.GetPerformanceServiceConfiguration(t.Context())
	g.Expect(err).To(MatchError(dbErr))
}

func TestWritePerformanceServiceConfiguration(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	next := models.PerformanceServiceConfiguration{RetentionPeriod: 7, Extensions: map[string]any{"region": "east"}}

	pool.ExpectQuery(updateConfigQuery).WithArgs(next.RetentionPeriod, next.Extensions, 1, 1).
		WillReturnRows(pool.NewRows(configColumns).AddRow(7, models.Extensions{"region": "east"}, int64(2)))
	saved, err := r.ReplacePerformanceServiceConfiguration(t.Context(), next)
	g.Expect(err).ToNot(HaveOccurred())
	next.Version = 2
	g.Expect(saved).To(Equal(&next))

	pool.ExpectQuery(updateConfigQuery).WithArgs(next.RetentionPeriod, next.Extensions, 1, 1).
		WillReturnRows(pool.NewRows(configColumns))
	_, err = r.ReplacePerformanceServiceConfiguration(t.Context(), next)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))
}

func TestEmptyExpectedVersionsSkipsVersionCheck(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	versions := []int64{}
	config := models.PerformanceServiceConfiguration{RetentionPeriod: 14}

	pool.ExpectQuery(updateConfigQuery).WithArgs(config.RetentionPeriod, config.Extensions, 1, 1).
		WillReturnRows(pool.NewRows(configColumns).AddRow(14, nil, int64(2)))
	saved, err := r.ReplacePerformanceServiceConfiguration(t.Context(), config, versions...)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.RetentionPeriod).To(Equal(14))

	pool.ExpectQuery(getConfigQuery).WithArgs(1).WillReturnRows(pool.NewRows(configColumns))
	_, err = r.PatchPerformanceServiceConfiguration(t.Context(), models.PerformanceServiceConfigurationPatch{}, versions...)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))
}

func TestPatchPerformanceServiceConfiguration(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	next := models.PerformanceServiceConfiguration{RetentionPeriod: 14, Extensions: map[string]any{"region": "west"}}
	patch := models.PerformanceServiceConfigurationPatch{RetentionPeriod: &next.RetentionPeriod}

	pool.ExpectBegin()
	pool.ExpectQuery("FOR UPDATE").WithArgs(1).WillReturnRows(pool.NewRows(configColumns).AddRow(7, models.Extensions{"region": "west"}, int64(1)))
	pool.ExpectQuery(updateConfigQuery).WithArgs(next.RetentionPeriod, next.Extensions, 1, 1).
		WillReturnRows(pool.NewRows(configColumns).AddRow(14, models.Extensions{"region": "west"}, int64(2)))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed) // pgx.BeginFunc defers rollback.
	saved, err := r.PatchPerformanceServiceConfiguration(t.Context(), patch)
	g.Expect(err).ToNot(HaveOccurred())
	next.Version = 2
	g.Expect(saved).To(Equal(&next))
}

func TestPatchPerformanceServiceConfigurationWithNoFields(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	current := models.PerformanceServiceConfiguration{Version: 1, RetentionPeriod: 7, Extensions: map[string]any{}}
	patch := models.PerformanceServiceConfigurationPatch{}

	pool.ExpectQuery(getConfigQuery).WithArgs(1).
		WillReturnRows(pool.NewRows(configColumns).AddRow(7, models.Extensions{}, int64(1)))
	result, err := r.PatchPerformanceServiceConfiguration(t.Context(), patch)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(result).To(Equal(&current))

	pool.ExpectQuery(getConfigQuery).WithArgs(1).WillReturnRows(pool.NewRows(configColumns))
	_, err = r.PatchPerformanceServiceConfiguration(t.Context(), patch)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))

	pool.ExpectQuery(getConfigQuery).WithArgs(1, []int64{1}).WillReturnRows(pool.NewRows(configColumns))
	_, err = r.PatchPerformanceServiceConfiguration(t.Context(), patch, 1)
	g.Expect(err).To(MatchError(repo.ErrPreconditionFailed))
}

func TestPatchPerformanceServiceConfigurationRollsBackFailedWrite(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	patch := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullNullable[map[string]any]()}
	dbErr := errors.New("update failed")

	pool.ExpectBegin()
	pool.ExpectQuery("FOR UPDATE").WithArgs(1).
		WillReturnRows(pool.NewRows(configColumns).AddRow(7, models.Extensions{"region": "east"}, int64(1)))
	pool.ExpectQuery(updateConfigQuery).WithArgs(7, models.Extensions(nil), 1, 1).
		WillReturnError(dbErr)
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed) // pgx.BeginFunc also defers rollback.

	updated, err := r.PatchPerformanceServiceConfiguration(t.Context(), patch)
	g.Expect(err).To(MatchError(dbErr))
	g.Expect(updated).To(BeNil())
}

func TestWritePerformanceServiceConfigurationRejectsInvalidRetention(t *testing.T) {
	g := NewWithT(t)
	r, _ := configRepository(t)
	invalid := []int{-1, 0}
	if math.MaxInt > math.MaxInt32 {
		invalid = append(invalid, math.MaxInt)
	}
	for _, days := range invalid {
		_, err := r.ReplacePerformanceServiceConfiguration(t.Context(), models.PerformanceServiceConfiguration{RetentionPeriod: days})
		g.Expect(err).To(MatchError(repo.ErrInvalidRetentionPeriod))
		_, err = r.PatchPerformanceServiceConfiguration(t.Context(), models.PerformanceServiceConfigurationPatch{RetentionPeriod: &days})
		g.Expect(err).To(MatchError(repo.ErrInvalidRetentionPeriod))
	}
}
