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

type PerformanceServiceConfigurationRepository interface {
	GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error)
	ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration) (*models.PerformanceServiceConfiguration, error)
	PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch) (*models.PerformanceServiceConfiguration, error)
}

type PerformanceRepository struct {
	Db svcutils.DBQuery
}

func (r *PerformanceRepository) GetPerformanceServiceConfiguration(ctx context.Context) (*models.PerformanceServiceConfiguration, error) {
	row := r.Db.QueryRow(ctx, `SELECT retention_period, extensions FROM performance_service_configuration WHERE id = 1`)
	return decodePerformanceServiceConfigurationRow(row)
}

func (r *PerformanceRepository) ReplacePerformanceServiceConfiguration(ctx context.Context, config models.PerformanceServiceConfiguration) (*models.PerformanceServiceConfiguration, error) {
	if err := validateRetentionPeriod(&config.RetentionPeriod); err != nil {
		return nil, err
	}
	row := r.Db.QueryRow(ctx, `UPDATE performance_service_configuration
		SET retention_period = $1, extensions = $2 WHERE id = 1
		RETURNING retention_period, extensions`, config.RetentionPeriod, config.Extensions)
	return decodePerformanceServiceConfigurationRow(row)
}

func (r *PerformanceRepository) PatchPerformanceServiceConfiguration(ctx context.Context, patch models.PerformanceServiceConfigurationPatch) (*models.PerformanceServiceConfiguration, error) {
	if patch.RetentionPeriod == nil && !patch.Extensions.IsSpecified() {
		return r.GetPerformanceServiceConfiguration(ctx)
	}
	if err := validateRetentionPeriod(patch.RetentionPeriod); err != nil {
		return nil, err
	}
	var saved *models.PerformanceServiceConfiguration
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `SELECT retention_period, extensions FROM performance_service_configuration WHERE id = 1 FOR UPDATE`)
		current, err := decodePerformanceServiceConfigurationRow(row)
		if err != nil {
			return err
		}
		patch.ApplyTo(current)
		locked := PerformanceRepository{Db: tx}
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

func decodePerformanceServiceConfigurationRow(row pgx.Row) (*models.PerformanceServiceConfiguration, error) {
	var config models.PerformanceServiceConfiguration
	var extensions []byte
	err := row.Scan(&config.RetentionPeriod, &extensions)
	if errors.Is(err, pgx.ErrNoRows) {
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
