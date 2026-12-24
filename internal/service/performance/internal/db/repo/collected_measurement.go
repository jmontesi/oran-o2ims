/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/im"
	"github.com/stephenafamo/bob/dialect/psql/sm"
	"github.com/stephenafamo/bob/dialect/psql/um"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// ErrInvalidCollectedMeasurement indicates a missing identifier or an invalid change timestamp.
var ErrInvalidCollectedMeasurement = errors.New("invalid collected measurement change")

// SaveCollectedMeasurement records one addition or removal. Supply one timestamp
// in TimeAdded when IsCurrentlyMeasured is true, or in TimeDeleted when false.
// Leave the other list empty. PostgreSQL ignores stale or repeated changes.
func (r *PerformanceRepository) SaveCollectedMeasurement(ctx context.Context, m models.CollectedMeasurement) error {
	if m.JobID == uuid.Nil || m.ObjectTypeId == uuid.Nil || m.PerformanceMeasurementDefinitionId == uuid.Nil {
		return ErrInvalidCollectedMeasurement
	}
	times, other := m.TimeAdded, m.TimeDeleted
	if !m.IsCurrentlyMeasured {
		times, other = other, times
	}
	if times == nil || len(*times) != 1 || (*times)[0].IsZero() || (other != nil && len(*other) != 0) {
		return ErrInvalidCollectedMeasurement
	}

	var query bob.Query
	if m.IsCurrentlyMeasured {
		query = psql.Insert(
			im.IntoAs("collected_measurement", "saved", "job_id", "object_type_id", "definition_id", "time_added", "is_currently_measured"),
			im.Values(psql.Arg(m.JobID, m.ObjectTypeId, m.PerformanceMeasurementDefinitionId, *times, true)),
			im.OnConflictOnConstraint("collected_measurement_pkey").DoUpdate(
				im.SetCol("time_added").To(psql.Raw("saved.time_added || EXCLUDED.time_added")),
				im.SetExcluded("is_currently_measured"),
				im.Where(psql.Raw("NOT saved.is_currently_measured")),
				im.Where(psql.Raw("EXCLUDED.time_added[1] > saved.time_deleted[cardinality(saved.time_deleted)]")),
			),
		)
	} else {
		// A removal only closes an existing measurement period.
		at := (*times)[0]
		query = psql.Update(
			um.Table("collected_measurement"),
			um.SetCol("time_deleted").To(psql.Raw("array_append(time_deleted, ?)", at)),
			um.SetCol("is_currently_measured").ToArg(false),
			um.Where(psql.Quote("job_id").EQ(psql.Arg(m.JobID))),
			um.Where(psql.Quote("object_type_id").EQ(psql.Arg(m.ObjectTypeId))),
			um.Where(psql.Quote("definition_id").EQ(psql.Arg(m.PerformanceMeasurementDefinitionId))),
			um.Where(psql.Raw("is_currently_measured")),
			um.Where(psql.Raw("time_added[cardinality(time_added)] < ?", at)),
		)
	}

	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return fmt.Errorf("build collected measurement change: %w", err)
	}
	if _, err = r.Db.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("save collected measurement: %w", err)
	}
	return nil
}

// ListCollectedMeasurements returns all measurement periods for the job, including closed periods.
func (r *PerformanceRepository) ListCollectedMeasurements(ctx context.Context, jobID uuid.UUID) ([]models.CollectedMeasurement, error) {
	query := psql.Select(
		sm.Columns("job_id", "object_type_id", "definition_id", "time_added", "time_deleted", "is_currently_measured"),
		sm.From("collected_measurement"),
		sm.Where(psql.Quote("job_id").EQ(psql.Arg(jobID))),
		sm.OrderBy(psql.Quote("object_type_id")).Asc(),
		sm.OrderBy(psql.Quote("definition_id")).Asc(),
	)
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("build collected measurement query: %w", err)
	}
	rows, err := r.Db.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("list collected measurements: %w", err)
	}
	measurements, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (models.CollectedMeasurement, error) {
		var m models.CollectedMeasurement
		err := row.Scan(&m.JobID, &m.ObjectTypeId, &m.PerformanceMeasurementDefinitionId,
			&m.TimeAdded, &m.TimeDeleted, &m.IsCurrentlyMeasured)
		if err != nil {
			return m, fmt.Errorf("scan collected measurement: %w", err)
		}
		return m, nil
	})
	if err != nil {
		return nil, fmt.Errorf("read collected measurements: %w", err)
	}
	return measurements, nil
}
