/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/im"
	"github.com/stephenafamo/bob/dialect/psql/sm"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

const jobPageSize = 100

var (
	ErrInvalidJobDefinition = errors.New("job requires an ID, a positive collection interval and measurement selection criteria")
	ErrInvalidJobFilter     = errors.New("job filters must be applied by the management layer")
	ErrInvalidPageMarker    = errors.New("invalid page marker")
)

// CreateJob preserves the ID assigned by the API or catalog.
func (r *PerformanceRepository) CreateJob(ctx context.Context, job models.MeasurementJob) (*models.MeasurementJob, error) {
	if job.ID == uuid.Nil || job.Definition.CollectionInterval < 1 || job.Definition.MeasurementSelectionCriteria == nil {
		return nil, ErrInvalidJobDefinition
	}
	if job.State == "" {
		job.State = pm.ACTIVE
	}
	if job.Status == "" {
		job.Status = pm.RUNNING
	}
	fields := svcutils.GetNonNilDBTagsFromStruct(job)
	delete(fields, "Version")
	columns, values := svcutils.GetColumnsAndValues(job, fields)
	return r.queryJob(ctx, psql.Insert(
		im.Into(job.TableName(), columns...),
		im.Values(psql.Arg(values...)),
		im.Returning(jobColumns()...),
	))
}

// GetJob looks up the IMS-assigned UUID. Consumer job IDs need not be unique.
func (r *PerformanceRepository) GetJob(ctx context.Context, id uuid.UUID) (*models.MeasurementJob, error) {
	job := models.MeasurementJob{}
	return r.queryJob(ctx, psql.Select(
		sm.Columns(jobColumns()...), sm.From(job.TableName()),
		sm.Where(psql.Quote(job.PrimaryKey()).EQ(psql.Arg(id))),
	))
}

// ListJobs returns stored jobs in ascending UUID order. Management merges
// them with catalog jobs and filters the combined results.
func (r *PerformanceRepository) ListJobs(ctx context.Context, request PageRequest) (Page[models.MeasurementJob], error) {
	var page Page[models.MeasurementJob]
	if request.Filter != "" {
		return page, ErrInvalidJobFilter
	}
	job := models.MeasurementJob{}
	id := psql.Quote(job.PrimaryKey())
	query := psql.Select(sm.Columns(jobColumns()...), sm.From(job.TableName()),
		sm.OrderBy(id).Asc(), sm.Limit(jobPageSize+1))
	if request.Next != "" {
		if len(request.Next) != base64.RawURLEncoding.EncodedLen(len(uuid.UUID{})) {
			return page, ErrInvalidPageMarker
		}
		cursor, err := base64.RawURLEncoding.Strict().DecodeString(request.Next)
		if err != nil || len(cursor) != len(uuid.UUID{}) {
			return page, ErrInvalidPageMarker
		}
		query.Apply(sm.Where(id.GT(psql.Arg(uuid.UUID(cursor)))))
	}

	rows, err := r.queryJobRows(ctx, query)
	if err != nil {
		return page, err
	}
	page.Items, err = pgx.CollectRows(rows, readJob)
	if err != nil {
		return page, fmt.Errorf("list measurement jobs: %w", err)
	}
	if len(page.Items) > jobPageSize {
		page.Items = page.Items[:jobPageSize]
		page.Next = base64.RawURLEncoding.EncodeToString(page.Items[jobPageSize-1].ID[:])
	}
	return page, nil
}

func (r *PerformanceRepository) queryJobRows(ctx context.Context, query bob.Query) (pgx.Rows, error) {
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("build measurement job query: %w", err)
	}
	rows, err := r.Db.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query measurement job: %w", err)
	}
	return rows, nil
}

func (r *PerformanceRepository) queryJob(ctx context.Context, query bob.Query) (*models.MeasurementJob, error) {
	rows, err := r.queryJobRows(ctx, query)
	if err != nil {
		return nil, err
	}
	job, err := pgx.CollectExactlyOneRow(rows, readJob)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, svcutils.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read measurement job: %w", err)
	}
	return &job, nil
}

// Keep the column order aligned with readJob for SELECT and INSERT RETURNING.
func jobColumns() []any {
	tags := svcutils.GetAllDBTagsFromStruct(models.MeasurementJob{})
	return []any{tags["ID"], tags["Version"], tags["Definition"], tags["State"], tags["Status"],
		tags["Preinstalled"], tags["Suspension"], tags["LastActiveAt"]}
}

// pgx's default JSON decoding rounds large integers in the extensions map.
func readJob(row pgx.CollectableRow) (models.MeasurementJob, error) {
	var job models.MeasurementJob
	var definition, suspension []byte
	if err := row.Scan(&job.ID, &job.Version, &definition, &job.State, &job.Status,
		&job.Preinstalled, &suspension, &job.LastActiveAt); err != nil {
		return job, fmt.Errorf("scan measurement job: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(definition))
	decoder.UseNumber()
	if err := decoder.Decode(&job.Definition); err != nil {
		return job, fmt.Errorf("decode job definition: %w", err)
	}
	if len(suspension) > 0 {
		if err := json.Unmarshal(suspension, &job.Suspension); err != nil {
			return job, fmt.Errorf("decode job suspension: %w", err)
		}
	}
	return job, nil
}
