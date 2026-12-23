/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"errors"
	"regexp"
	"testing"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

const retentionQuery = "SELECT retention_period FROM performance_service_configuration .*FOR SHARE"

func TestDeleteExpiredJobsSkipsWhenLockIsHeld(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	pool.ExpectBegin()
	pool.ExpectQuery("pg_try_advisory_xact_lock").WithArgs(pgxmock.AnyArg()).
		WillReturnRows(pool.NewRows([]string{"locked"}).AddRow(false))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	deleted, ran, err := r.DeleteExpiredJobs(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(ran).To(BeFalse())
	g.Expect(deleted).To(BeZero())
}

func TestDeleteExpiredJobs(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	ctx := t.Context()
	pool.ExpectBegin()
	pool.ExpectQuery("pg_try_advisory_xact_lock").WithArgs(pgxmock.AnyArg()).
		WillReturnRows(pool.NewRows([]string{"locked"}).AddRow(true))
	pool.ExpectQuery(retentionQuery).WithArgs(1).
		WillReturnRows(pool.NewRows([]string{"retention_period"}).AddRow(7))
	const deleteExpired = `DELETE FROM measurement_job
		WHERE (("state" = 'DEPRECATED') AND NOT "preinstalled"
		AND CURRENT_TIMESTAMP - "last_active_at" >= make_interval(days => $1))`
	pool.ExpectExec("^" + regexp.QuoteMeta(deleteExpired) + "$").WithArgs(7).
		WillReturnResult(pgxmock.NewResult("DELETE", 2))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed) // pgx.BeginFunc defers rollback.
	deleted, ran, err := r.DeleteExpiredJobs(ctx)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(ran).To(BeTrue())
	g.Expect(deleted).To(Equal(int64(2)))
}

func TestDeleteExpiredJobsRollsBackOnFailure(t *testing.T) {
	failure := errors.New("database unavailable")
	for _, step := range []string{"lock", "read retention", "invalid retention", "delete"} {
		t.Run(step, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			wantErr := failure
			pool.ExpectBegin()
			lock := pool.ExpectQuery("pg_try_advisory_xact_lock").WithArgs(pgxmock.AnyArg())
			if step == "lock" {
				lock.WillReturnError(failure)
			} else {
				lock.WillReturnRows(pool.NewRows([]string{"locked"}).AddRow(true))
				read := pool.ExpectQuery(retentionQuery).WithArgs(1)
				switch step {
				case "read retention":
					read.WillReturnError(failure)
				case "invalid retention":
					read.WillReturnRows(pool.NewRows([]string{"retention_period"}).AddRow(0))
					wantErr = repo.ErrInvalidRetentionPeriod
				case "delete":
					read.WillReturnRows(pool.NewRows([]string{"retention_period"}).AddRow(7))
					pool.ExpectExec("DELETE FROM measurement_job").WithArgs(7).WillReturnError(failure)
				}
			}
			pool.ExpectRollback()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
			deleted, ran, err := r.DeleteExpiredJobs(t.Context())
			g.Expect(err).To(MatchError(wantErr))
			g.Expect(ran).To(BeFalse())
			g.Expect(deleted).To(BeZero())
		})
	}
}
