/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/sm"
	"github.com/stephenafamo/bob/dialect/psql/um"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

//go:generate mockgen -source=service_configuration.go -destination=generated/mock_repo.generated.go -package=generated

// ErrInvalidRetentionPeriod indicates that the retention period is outside the supported range in days.
var ErrInvalidRetentionPeriod = errors.New("invalid retention period")

// ErrPreconditionFailed indicates that no configuration matched the supplied versions.
var ErrPreconditionFailed = errors.New("performance service configuration version mismatch")

// PerformanceServiceConfigurationRepository reads and updates the service's single configuration.
// An omitted or empty expectedVersions list skips the version check. Otherwise, one version must match.
type PerformanceServiceConfigurationRepository interface {
	GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error)
	ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error)
	PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error)
}

// PerformanceRepository stores the performance service configuration in PostgreSQL.
type PerformanceRepository struct {
	Db svcutils.DBQuery
}

var _ PerformanceServiceConfigurationRepository = (*PerformanceRepository)(nil)

// GetPerformanceServiceConfiguration returns the current settings and their version.
func (r *PerformanceRepository) GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error) {
	configs, err := svcutils.FindAll[models.PerformanceServiceConfiguration](ctx, r.Db)
	if err != nil {
		return nil, err
	}
	if len(configs) == 0 {
		return nil, svcutils.ErrNotFound
	}
	return &configs[0], nil
}

func (r *PerformanceRepository) getConfiguration(ctx context.Context, forUpdate bool, expectedVersions []int64) (*models.PerformanceServiceConfiguration, error) {
	var config models.PerformanceServiceConfiguration
	query := psql.Select(
		sm.Columns(svcutils.GetAllDBTagsFromStruct(config).Columns()...),
		sm.From(config.TableName()),
		sm.Where(configurationFilter(expectedVersions)),
	)
	if forUpdate {
		query.Apply(sm.ForUpdate())
	}
	return r.queryConfiguration(ctx, query, expectedVersions)
}

// ReplacePerformanceServiceConfiguration replaces all settings and increments the stored version.
func (r *PerformanceRepository) ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error) {
	if err := validateRetentionPeriod(&config.RetentionPeriod); err != nil {
		return nil, err
	}
	query := psql.Update(
		um.Table(config.TableName()),
		um.SetCol("retention_period").ToArg(config.RetentionPeriod),
		um.SetCol("extensions").ToArg(config.Extensions),
		um.SetCol("version").To(psql.Quote("version").Plus(psql.Arg(1))),
		um.Where(configurationFilter(expectedVersions)),
		um.Returning(svcutils.GetAllDBTagsFromStruct(config).Columns()...),
	)
	return r.queryConfiguration(ctx, query, expectedVersions)
}

// PatchPerformanceServiceConfiguration applies the supplied fields atomically.
// An empty patch returns the current configuration at its existing version.
func (r *PerformanceRepository) PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error) {
	if patch.RetentionPeriod == nil && !patch.Extensions.IsSpecified() {
		return r.getConfiguration(ctx, false, expectedVersions)
	}
	if err := validateRetentionPeriod(patch.RetentionPeriod); err != nil {
		return nil, err
	}
	var saved *models.PerformanceServiceConfiguration
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getConfiguration(ctx, true, expectedVersions)
		if err != nil {
			return err
		}
		patch.ApplyTo(current)
		saved, err = locked.ReplacePerformanceServiceConfiguration(ctx, *current)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("patch performance service configuration: %w", err)
	}
	return saved, nil
}

func validateRetentionPeriod(days *int) error {
	if days != nil && (*days < 1 || *days > math.MaxInt32) {
		return fmt.Errorf("%w: must be between 1 and %d days", ErrInvalidRetentionPeriod, math.MaxInt32)
	}
	return nil
}

func configurationFilter(expectedVersions []int64) psql.Expression {
	row := psql.Quote("id").EQ(psql.Arg(1))
	if len(expectedVersions) == 0 {
		return row
	}
	return psql.And(row, psql.Quote("version").EQ(psql.Any(psql.Arg(expectedVersions))))
}

func (r *PerformanceRepository) queryConfiguration(ctx context.Context, query bob.Query, expectedVersions []int64) (*models.PerformanceServiceConfiguration, error) {
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("build performance service configuration query: %w", err)
	}
	config, err := svcutils.ExecuteCollectExactlyOneRow[models.PerformanceServiceConfiguration](ctx, r.Db, sql, args)
	if len(expectedVersions) > 0 && errors.Is(err, svcutils.ErrNotFound) {
		return nil, ErrPreconditionFailed
	}
	return config, err
}
