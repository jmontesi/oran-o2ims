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

// ConfigurationPreconditions applies the parsed strong If-Match and weak
// If-None-Match conditions to a configuration write. A zero value is unconditional.
type ConfigurationPreconditions struct {
	MatchVersions    []int64
	NonMatchVersions []int64
	MatchAny         bool
	NonMatchAny      bool
}

// PerformanceServiceConfigurationRepository reads and updates the service's single configuration.
type PerformanceServiceConfigurationRepository interface {
	GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error)
	ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration, conditions ConfigurationPreconditions) (*models.PerformanceServiceConfiguration, error)
	PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch, conditions ConfigurationPreconditions) (*models.ConfigurationPatchResult, error)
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

func (r *PerformanceRepository) getConfiguration(ctx context.Context, forUpdate bool, conditions ConfigurationPreconditions) (*models.PerformanceServiceConfiguration, error) {
	var config models.PerformanceServiceConfiguration
	query := psql.Select(
		sm.Columns(svcutils.GetAllDBTagsFromStruct(config).Columns()...),
		sm.From(config.TableName()),
		sm.Where(configurationFilter(conditions)),
	)
	if forUpdate {
		query.Apply(sm.ForUpdate())
	}
	return r.queryConfiguration(ctx, query, conditions)
}

// ReplacePerformanceServiceConfiguration replaces all settings and increments the stored version.
func (r *PerformanceRepository) ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration, conditions ConfigurationPreconditions) (*models.PerformanceServiceConfiguration, error) {
	if err := validateRetentionPeriod(&config.RetentionPeriod); err != nil {
		return nil, err
	}
	query := psql.Update(
		um.Table(config.TableName()),
		um.SetCol("retention_period").ToArg(config.RetentionPeriod),
		um.SetCol("extensions").ToArg(config.Extensions),
		um.SetCol("version").To(psql.Quote("version").Plus(psql.Arg(1))),
		um.Where(configurationFilter(conditions)),
		um.Returning(svcutils.GetAllDBTagsFromStruct(config).Columns()...),
	)
	return r.queryConfiguration(ctx, query, conditions)
}

// PatchPerformanceServiceConfiguration applies the merge patch and computes
// the response against the same locked version. A no-op preserves the version.
func (r *PerformanceRepository) PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch, conditions ConfigurationPreconditions) (*models.ConfigurationPatchResult, error) {
	if patch.IsEmpty() {
		current, err := r.getConfiguration(ctx, false, conditions)
		if err != nil {
			return nil, err
		}
		return &models.ConfigurationPatchResult{Configuration: current}, nil
	}
	if err := validateRetentionPeriod(patch.RetentionPeriod); err != nil {
		return nil, err
	}
	var result models.ConfigurationPatchResult
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getConfiguration(ctx, true, conditions)
		if err != nil {
			return err
		}
		next := *current
		patch.ApplyTo(&next)
		result.Configuration = current
		result.Changes = models.ConfigurationChanges(current, &next)
		if result.Changes.IsEmpty() {
			return nil
		}
		result.Configuration, err = locked.ReplacePerformanceServiceConfiguration(ctx, next, ConfigurationPreconditions{})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("patch performance service configuration: %w", err)
	}
	return &result, nil
}

func validateRetentionPeriod(days *int) error {
	if days != nil && (*days < 1 || *days > math.MaxInt32) {
		return fmt.Errorf("%w: must be between 1 and %d days", ErrInvalidRetentionPeriod, math.MaxInt32)
	}
	return nil
}

func configurationFilter(conditions ConfigurationPreconditions) psql.Expression {
	row := psql.Quote("id").EQ(psql.Arg(1))
	filters := []bob.Expression{row}
	version := psql.Quote("version")
	if len(conditions.MatchVersions) > 0 {
		filters = append(filters, version.EQ(psql.Any(psql.Arg(conditions.MatchVersions))))
	}
	if conditions.NonMatchAny {
		// Migration creates the singleton and writes never insert it.
		filters = append(filters, psql.Raw("FALSE"))
	} else if len(conditions.NonMatchVersions) > 0 {
		filters = append(filters, psql.Not(version.EQ(psql.Any(psql.Arg(conditions.NonMatchVersions)))))
	}
	return psql.And(filters...)
}

func (r *PerformanceRepository) queryConfiguration(ctx context.Context, query bob.Query, conditions ConfigurationPreconditions) (*models.PerformanceServiceConfiguration, error) {
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("build performance service configuration query: %w", err)
	}
	config, err := svcutils.ExecuteCollectExactlyOneRow[models.PerformanceServiceConfiguration](ctx, r.Db, sql, args)
	conditional := conditions.MatchAny || conditions.NonMatchAny || len(conditions.MatchVersions) > 0 || len(conditions.NonMatchVersions) > 0
	if conditional && errors.Is(err, svcutils.ErrNotFound) {
		return nil, ErrPreconditionFailed
	}
	return config, err
}
