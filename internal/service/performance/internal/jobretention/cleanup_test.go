/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package jobretention_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/jobretention"
)

func TestRunCleanupReturnsRepositoryError(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	repository := generated.NewMockRepository(gomock.NewController(t))
	worker := jobretention.Worker{Repository: repository}
	failure := errors.New("database unavailable")
	repository.EXPECT().DeleteExpiredJobs(ctx).Return(int64(0), false, failure)
	g.Expect(worker.RunCleanup(ctx)).To(MatchError(failure))
}

func TestCleanupRetriesOnNextTickAndStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		repository := generated.NewMockRepository(gomock.NewController(t))
		worker := jobretention.Worker{Repository: repository}
		failure := errors.New("database unavailable")

		// A failed transaction and a busy lock both allow the next pass.
		gomock.InOrder(
			repository.EXPECT().DeleteExpiredJobs(ctx).Return(int64(0), false, failure),
			repository.EXPECT().DeleteExpiredJobs(ctx).Return(int64(0), false, nil),
			repository.EXPECT().DeleteExpiredJobs(ctx).Return(int64(0), true, nil),
		)
		go worker.Start(ctx, jobretention.CleanupInterval)
		time.Sleep(2 * time.Hour)
		synctest.Wait()
		cancel()
		synctest.Wait()
	})
}
