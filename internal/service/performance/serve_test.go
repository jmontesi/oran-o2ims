/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package performance

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
)

func TestBackgroundWorkersStopBeforeClose(t *testing.T) {
	g := NewWithT(t)
	var workers backgroundWorkers
	ctx, cancel := context.WithCancel(t.Context())
	var exited atomic.Bool
	workers.start(ctx, func(ctx context.Context) {
		<-ctx.Done()
		exited.Store(true)
	})
	cancel()
	var closedBeforeExit bool
	workers.stop(5*time.Second, func() { closedBeforeExit = !exited.Load() })
	g.Expect(closedBeforeExit).To(BeFalse())
}

func TestBackgroundWorkersWaitTimesOut(t *testing.T) {
	g := NewWithT(t)
	var workers backgroundWorkers
	release := make(chan struct{})
	workers.start(context.Background(), func(context.Context) { <-release })
	g.Expect(workers.wait(10 * time.Millisecond)).To(BeFalse())
	close(release)
	g.Expect(workers.wait(5 * time.Second)).To(BeTrue())
}

type fakeReporter struct {
	started chan struct{}
}

func (f *fakeReporter) Start(ctx context.Context) error {
	close(f.started)
	<-ctx.Done()
	return nil
}

func (f *fakeReporter) SyncSubscription(context.Context, models.PerformanceSubscription) error {
	return nil
}

func (f *fakeReporter) RemoveSubscription(context.Context, uuid.UUID) error { return nil }

func TestReporterBackground(t *testing.T) {
	g := NewWithT(t)
	g.Expect(reporterBackground(nil)).To(BeNil())

	fake := &fakeReporter{started: make(chan struct{})}
	background := reporterBackground(fake)
	g.Expect(background).ToNot(BeNil())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- background(ctx) }()
	select {
	case <-fake.started:
	case <-time.After(5 * time.Second):
		t.Fatal("reporter did not start")
	}
	cancel()
	select {
	case err := <-done:
		g.Expect(err).ToNot(HaveOccurred())
	case <-time.After(5 * time.Second):
		t.Fatal("reporter did not stop")
	}
}

func TestStartRepositoryWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		repository := generated.NewMockRepository(gomock.NewController(t))
		repository.EXPECT().DeleteExpiredJobs(ctx).Return(int64(0), true, nil)
		repository.EXPECT().ApplyDueJobTransitions(ctx).Return(0, nil)
		var workers backgroundWorkers
		workers.startRepository(ctx, repository)
		synctest.Wait()
		cancel()
		synctest.Wait()
	})
}

func TestStartRepositoryWorkersSkipsConfigOnlyRepository(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		repository := generated.NewMockPerformanceServiceConfigurationRepository(gomock.NewController(t))
		var workers backgroundWorkers
		workers.startRepository(ctx, repository)
		synctest.Wait()
		cancel()
		synctest.Wait()
	})
}
