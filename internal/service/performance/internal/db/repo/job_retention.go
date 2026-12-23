/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/sm"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// All performance replicas use the same advisory lock key ("PMCLEAN").
const performanceCleanupAdvisoryLockKey int64 = 0x504d434c45414e

// DeleteExpiredJobs counts retention from the end of the last active period.
// If another replica holds the transaction lock, it returns (0, false, nil).
func (r *PerformanceRepository) DeleteExpiredJobs(ctx context.Context) (int64, bool, error) {
	var deleted int64
	var ran bool
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock($1)", performanceCleanupAdvisoryLockKey).Scan(&ran); err != nil {
			return fmt.Errorf("acquire measurement job cleanup lock: %w", err)
		}
		if !ran {
			return nil
		}

		// Keep the policy stable until the delete commits. Other readers can still use the row.
		sql, args, err := psql.Select(
			sm.Columns("retention_period"),
			sm.From(models.PerformanceServiceConfiguration{}.TableName()),
			sm.Where(configurationFilter(ConfigurationPreconditions{})),
			sm.ForShare(),
		).Build(ctx)
		if err != nil {
			return fmt.Errorf("build retention period query: %w", err)
		}
		var retentionDays int
		if err := tx.QueryRow(ctx, sql, args...).Scan(&retentionDays); err != nil {
			return fmt.Errorf("read retention period: %w", err)
		}
		if err := validateRetentionPeriod(&retentionDays); err != nil {
			return err
		}

		dbTags := svcutils.GetAllDBTagsFromStruct(models.MeasurementJob{})
		// A NULL last_active_at never matches, so cleanup keeps jobs with unknown activity.
		expired := psql.Raw("CURRENT_TIMESTAMP - ? >= make_interval(days => ?)",
			psql.Quote(dbTags["LastActiveAt"]), retentionDays)

		deleted, err = svcutils.Delete[models.MeasurementJob](ctx, tx, psql.And(
			psql.Quote(dbTags["State"]).EQ(psql.S(string(pm.DEPRECATED))),
			psql.Not(psql.Quote(dbTags["Preinstalled"])),
			expired,
		))
		return err
	})
	if err != nil {
		return 0, false, fmt.Errorf("clean up expired measurement jobs: %w", err)
	}
	return deleted, ran, nil
}
