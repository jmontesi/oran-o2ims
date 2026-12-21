/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package serviceconfig_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

func TestRunCleanupReadsCurrentRetention(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	repository := generated.NewMockRepository(gomock.NewController(t))
	cleanup := serviceconfig.Cleanup{Repository: repository}
	for _, days := range []int{7, 3} {
		config := &models.PerformanceServiceConfiguration{RetentionPeriod: days, Extensions: models.Extensions{"region": "east"}}
		repository.EXPECT().GetPerformanceServiceConfiguration(ctx).Return(config, nil)
		repository.EXPECT().DeleteExpiredJobs(ctx, days).Return(int64(1), true, nil)
		g.Expect(cleanup.RunCleanup(ctx)).ToNot(HaveOccurred())
	}
}

func TestCleanupRetriesOnNextTickAndStopsOnCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		repository := generated.NewMockRepository(gomock.NewController(t))
		cleanup := serviceconfig.Cleanup{Repository: repository}
		config := &models.PerformanceServiceConfiguration{RetentionPeriod: 7}
		failure := errors.New("database unavailable")

		// A failed read, a failed delete and a busy lock all allow the next pass.
		gomock.InOrder(
			repository.EXPECT().GetPerformanceServiceConfiguration(ctx).Return(nil, failure),
			repository.EXPECT().GetPerformanceServiceConfiguration(ctx).Return(config, nil),
			repository.EXPECT().DeleteExpiredJobs(ctx, 7).Return(int64(0), false, failure),
			repository.EXPECT().GetPerformanceServiceConfiguration(ctx).Return(config, nil),
			repository.EXPECT().DeleteExpiredJobs(ctx, 7).Return(int64(0), false, nil),
			repository.EXPECT().GetPerformanceServiceConfiguration(ctx).Return(config, nil),
			repository.EXPECT().DeleteExpiredJobs(ctx, 7).Return(int64(0), true, nil),
		)
		go cleanup.Start(ctx, serviceconfig.CleanupInterval)
		time.Sleep(3 * time.Hour)
		synctest.Wait()
		cancel()
		synctest.Wait()
	})
}
