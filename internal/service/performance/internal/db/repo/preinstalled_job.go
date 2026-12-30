/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/im"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// InitializePreinstalledJobs inserts missing jobs and refreshes the
// definition of existing preinstalled jobs when it differs. It preserves
// lifecycle state and measurement history, never updates consumer-created
// jobs, and leaves jobs absent from the supplied batch untouched.
func (r *PerformanceRepository) InitializePreinstalledJobs(
	ctx context.Context, jobs []models.MeasurementJob,
) error {
	if len(jobs) == 0 {
		return nil
	}

	seen := make(map[uuid.UUID]struct{}, len(jobs))
	for _, job := range jobs {
		if err := validateNewJob(job.ID, job.Definition); err != nil {
			return err
		}
		if _, found := seen[job.ID]; found {
			return ErrInvalidJobDefinition
		}
		seen[job.ID] = struct{}{}
	}

	job := models.MeasurementJob{}
	query := psql.Insert(
		im.Into(job.TableName(), "id", "definition", "state", "status", "preinstalled"),
		im.OnConflict("id").DoUpdate(
			im.SetCol("definition").To(im.Excluded("definition")),
			im.SetCol("version").To(psql.Quote("measurement_job", "version").Plus(psql.Raw("1"))),
			im.Where(psql.Raw("measurement_job.preinstalled = true AND measurement_job.definition IS DISTINCT FROM EXCLUDED.definition")),
		),
	)
	// Insert in a stable order so concurrent initializers acquire key locks in
	// the same sequence and cannot deadlock on the same IDs.
	ordered := append([]models.MeasurementJob(nil), jobs...)
	slices.SortFunc(ordered, func(a, b models.MeasurementJob) int {
		return bytes.Compare(a.ID[:], b.ID[:])
	})
	// The catalog supplies a small bounded set of jobs, so one statement is
	// sufficient. Very large batches would need chunking to stay below
	// PostgreSQL's parameter limit.
	for _, job := range ordered {
		definition := canonicalizeJobDefinition(job.Definition)
		query.Apply(im.Values(psql.Arg(
			job.ID, definition, pm.ACTIVE, pm.RUNNING, true,
		)))
	}

	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return fmt.Errorf("build initialize preinstalled jobs query: %w", err)
	}
	if _, err := r.Db.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("initialize preinstalled jobs: %w", err)
	}
	return nil
}
