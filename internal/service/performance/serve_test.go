/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package performance

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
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
