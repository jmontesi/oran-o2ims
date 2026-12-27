/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package joblifecycle_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/joblifecycle"
)

func TestRunOnce(t *testing.T) {
	g := NewWithT(t)
	repository := generated.NewMockRepository(gomock.NewController(t))
	worker := joblifecycle.Worker{Repository: repository}
	repository.EXPECT().ApplyDueJobTransitions(t.Context()).Return(2, nil)
	g.Expect(worker.RunOnce(t.Context())).To(Succeed())
}

func TestRunOnceReturnsRepositoryError(t *testing.T) {
	g := NewWithT(t)
	repository := generated.NewMockRepository(gomock.NewController(t))
	worker := joblifecycle.Worker{Repository: repository}
	failure := errors.New("database unavailable")
	repository.EXPECT().ApplyDueJobTransitions(t.Context()).Return(0, failure)
	g.Expect(worker.RunOnce(t.Context())).To(MatchError(failure))
}

func TestStartRunsImmediatelyAndOnTicks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		repository := generated.NewMockRepository(gomock.NewController(t))
		worker := joblifecycle.Worker{Repository: repository}
		gomock.InOrder(
			repository.EXPECT().ApplyDueJobTransitions(ctx).Return(0, nil),
			repository.EXPECT().ApplyDueJobTransitions(ctx).Return(1, nil),
			repository.EXPECT().ApplyDueJobTransitions(ctx).Return(0, nil),
		)
		done := make(chan struct{})
		go func() {
			worker.Start(ctx, time.Minute)
			close(done)
		}()
		time.Sleep(2*time.Minute + time.Second)
		synctest.Wait()
		cancel()
		synctest.Wait()
		g.Expect(done).To(BeClosed())
	})
}

func TestStartRetriesAfterErrorAndStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		repository := generated.NewMockRepository(gomock.NewController(t))
		worker := joblifecycle.Worker{Repository: repository}
		failure := errors.New("database unavailable")
		gomock.InOrder(
			repository.EXPECT().ApplyDueJobTransitions(ctx).Return(0, failure),
			repository.EXPECT().ApplyDueJobTransitions(ctx).Return(0, nil),
		)
		done := make(chan struct{})
		go func() {
			worker.Start(ctx, time.Minute)
			close(done)
		}()
		time.Sleep(time.Minute + time.Second)
		synctest.Wait()
		cancel()
		synctest.Wait()
		g.Expect(done).To(BeClosed())
	})
}
