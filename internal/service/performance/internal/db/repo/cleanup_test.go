/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func TestDeleteExpiredJobsSkipsWhenLockIsHeld(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	pool.ExpectBegin()
	pool.ExpectQuery("pg_try_advisory_xact_lock").WithArgs(pgxmock.AnyArg()).
		WillReturnRows(pool.NewRows([]string{"locked"}).AddRow(false))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	deleted, ran, err := r.DeleteExpiredJobs(t.Context(), 7)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(ran).To(BeFalse())
	g.Expect(deleted).To(BeZero())
}

func TestDeleteExpiredJobs(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	ctx := t.Context()
	_, ran, err := r.DeleteExpiredJobs(ctx, 0)
	g.Expect(err).To(MatchError(repo.ErrInvalidRetentionPeriod))
	g.Expect(ran).To(BeFalse())

	pool.ExpectBegin()
	pool.ExpectQuery("pg_try_advisory_xact_lock").WithArgs(pgxmock.AnyArg()).
		WillReturnRows(pool.NewRows([]string{"locked"}).AddRow(true))
	pool.ExpectExec("DELETE FROM measurement_job.*last_active_at").WithArgs(7).WillReturnResult(pgxmock.NewResult("DELETE", 2))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed) // pgx.BeginFunc defers rollback.
	deleted, ran, err := r.DeleteExpiredJobs(ctx, 7)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(ran).To(BeTrue())
	g.Expect(deleted).To(Equal(int64(2)))
}

func TestDeleteExpiredJobsRollsBackOnFailure(t *testing.T) {
	failure := errors.New("database unavailable")
	for _, step := range []string{"lock", "delete"} {
		t.Run(step, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			pool.ExpectBegin()
			lock := pool.ExpectQuery("pg_try_advisory_xact_lock").WithArgs(pgxmock.AnyArg())
			if step == "lock" {
				lock.WillReturnError(failure)
			} else {
				lock.WillReturnRows(pool.NewRows([]string{"locked"}).AddRow(true))
				pool.ExpectExec("DELETE FROM measurement_job").WithArgs(7).WillReturnError(failure)
			}
			pool.ExpectRollback()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
			deleted, ran, err := r.DeleteExpiredJobs(t.Context(), 7)
			g.Expect(err).To(MatchError(failure))
			g.Expect(ran).To(BeFalse())
			g.Expect(deleted).To(BeZero())
		})
	}
}
