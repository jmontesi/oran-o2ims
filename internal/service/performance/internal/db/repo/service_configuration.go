/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

//go:generate mockgen -source=service_configuration.go -destination=generated/mock_repo.generated.go -package=generated

var ErrInvalidRetentionPeriod = errors.New("invalid retention period")
var ErrPreconditionFailed = errors.New("performance service configuration version mismatch")

// Omit expectedVersions for an unconditional write. Otherwise, one version must match.
type PerformanceServiceConfigurationRepository interface {
	GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error)
	ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error)
	PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error)
}

type PerformanceRepository struct {
	Db svcutils.DBQuery
}

func (r *PerformanceRepository) GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error) {
	return r.getConfiguration(ctx, false, nil)
}

func (r *PerformanceRepository) getConfiguration(ctx context.Context, forUpdate bool, expectedVersions []int64) (*models.PerformanceServiceConfiguration, error) {
	query := `SELECT retention_period, extensions, version FROM performance_service_configuration
		WHERE id = 1 AND ($1::bigint[] IS NULL OR version = ANY($1))`
	if forUpdate {
		query += " FOR UPDATE"
	}
	return decodePerformanceServiceConfigurationRow(r.Db.QueryRow(ctx, query, expectedVersions), expectedVersions != nil)
}

func (r *PerformanceRepository) ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration, expectedVersions ...int64) (*models.PerformanceServiceConfiguration, error) {
	if err := validateRetentionPeriod(&config.RetentionPeriod); err != nil {
		return nil, err
	}
	row := r.Db.QueryRow(ctx, `UPDATE performance_service_configuration
		SET retention_period = $1, extensions = $2, version = version + 1
		WHERE id = 1 AND ($3::bigint[] IS NULL OR version = ANY($3))
		RETURNING retention_period, extensions, version`, config.RetentionPeriod, config.Extensions, expectedVersions)
	return decodePerformanceServiceConfigurationRow(row, expectedVersions != nil)
}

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

func decodePerformanceServiceConfigurationRow(row pgx.Row, conditional bool) (*models.PerformanceServiceConfiguration, error) {
	var config models.PerformanceServiceConfiguration
	var extensions []byte
	err := row.Scan(&config.RetentionPeriod, &extensions, &config.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		if conditional {
			return nil, ErrPreconditionFailed
		}
		return nil, svcutils.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("access performance service configuration: %w", err)
	}
	if extensions != nil {
		// Keep arbitrary JSON integers exact when a later PATCH writes the map back.
		decoder := json.NewDecoder(bytes.NewReader(extensions))
		decoder.UseNumber()
		if err := decoder.Decode(&config.Extensions); err != nil {
			return nil, fmt.Errorf("decode performance service configuration extensions: %w", err)
		}
	}
	return &config, nil
}
