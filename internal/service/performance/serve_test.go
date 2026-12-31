/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package performance

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

type stubCatalog struct{ pmdictionary.Catalog }
type stubResolver struct{ resolver.ScopeResolver }
type stubEvaluator struct{ thanos.Evaluator }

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

func TestRunWithRestartRetries(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	runWithRestart(ctx, "test", time.Millisecond, func(context.Context) error {
		calls++
		if calls == 3 {
			cancel()
			return nil
		}
		return errors.New("boom")
	})
	g.Expect(calls).To(Equal(3))
}

func TestRunWithRestartStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		runWithRestart(ctx, "test", time.Millisecond, func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runWithRestart did not stop")
	}
}

func TestRunWithRestartCancellationInterruptsBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	enteredBackoff := make(chan struct{})
	done := make(chan struct{})
	go func() {
		runWithRestart(ctx, "test", time.Hour, func(context.Context) error {
			close(enteredBackoff)
			return nil
		})
		close(done)
	}()
	<-enteredBackoff
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("runWithRestart did not interrupt backoff on cancellation")
	}
}

func TestEnsureReporterHolder(t *testing.T) {
	g := NewWithT(t)
	fake := &callbackReporter{start: func(context.Context) error { return nil }}
	config := &api.PerformanceServerConfig{Reporter: fake}
	injected, holder := ensureReporterHolder(config)
	g.Expect(injected).To(Equal(fake))
	g.Expect(holder).To(BeNil())
	g.Expect(config.Reporter).To(Equal(fake))

	config = &api.PerformanceServerConfig{}
	injected, holder = ensureReporterHolder(config)
	g.Expect(injected).To(BeNil())
	g.Expect(holder).ToNot(BeNil())
	g.Expect(config.Reporter).To(Equal(holder))
}

func TestBuildDeliveryRuntimeFallsBackToInjectedReporter(t *testing.T) {
	g := NewWithT(t)
	fake := &callbackReporter{start: func(context.Context) error { return nil }}
	config := &api.PerformanceServerConfig{Reporter: fake}
	runtime, err := buildDeliveryRuntime(context.Background(), config, struct{}{}, nil, fake, nil)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(runtime.reporter).To(Equal(fake))
	g.Expect(runtime.notifier).To(BeNil())
	g.Expect(runtime.listener).To(BeNil())
}

func TestParseGlobalCloudID(t *testing.T) {
	g := NewWithT(t)
	id, configured, err := parseGlobalCloudID("undefined")
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(configured).To(BeFalse())
	g.Expect(id).To(Equal(uuid.Nil))

	id, configured, err = parseGlobalCloudID(uuid.Nil.String())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(configured).To(BeFalse())
	g.Expect(id).To(Equal(uuid.Nil))

	_, _, err = parseGlobalCloudID("not-a-uuid")
	g.Expect(err).To(HaveOccurred())

	valid := uuid.New()
	id, configured, err = parseGlobalCloudID(valid.String())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(configured).To(BeTrue())
	g.Expect(id).To(Equal(valid))
}

func TestBuildDeliveryRuntimeRejectsMalformedCloudIDWithoutDependencies(t *testing.T) {
	g := NewWithT(t)
	config := &api.PerformanceServerConfig{GlobalCloudID: "not-a-uuid"}
	_, err := buildDeliveryRuntime(context.Background(), config, nil, nil, nil, nil)
	g.Expect(err).To(HaveOccurred())
}

func TestBuildDeliveryRuntimeDisablesReporterWithoutCloudID(t *testing.T) {
	g := NewWithT(t)
	config := &api.PerformanceServerConfig{
		Catalog:       stubCatalog{},
		Resolver:      stubResolver{},
		Evaluator:     stubEvaluator{},
		GlobalCloudID: "undefined",
	}
	holder := reporter.NewHolder()
	runtime, err := buildDeliveryRuntime(
		context.Background(), config, &repo.PerformanceRepository{}, nil, nil, holder,
	)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(runtime.notifier).To(BeNil())
	g.Expect(runtime.listener).To(BeNil())
	g.Expect(runtime.reporter).To(BeNil())
	g.Expect(holder.Start(context.Background())).ToNot(Succeed())
}

type callbackReporter struct {
	start func(context.Context) error
}

func (c *callbackReporter) Start(ctx context.Context) error { return c.start(ctx) }
func (c *callbackReporter) SyncSubscription(context.Context, models.PerformanceSubscription) error {
	return nil
}
func (c *callbackReporter) RemoveSubscription(context.Context, uuid.UUID) error { return nil }

func TestStartDeliveryOrder(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	notifierStarted := make(chan struct{})
	listenerStarted := make(chan struct{})
	reporterStarted := make(chan struct{})
	var mu sync.Mutex
	var order []string
	record := func(name string) {
		mu.Lock()
		order = append(order, name)
		mu.Unlock()
	}
	runtime := deliveryRuntime{
		notifier: func(ctx context.Context) error {
			record("notifier")
			close(notifierStarted)
			<-ctx.Done()
			return nil
		},
		listener: func(ctx context.Context) {
			<-notifierStarted
			record("listener")
			close(listenerStarted)
			<-ctx.Done()
		},
		reporter: &callbackReporter{start: func(ctx context.Context) error {
			<-listenerStarted
			record("reporter")
			close(reporterStarted)
			<-ctx.Done()
			return nil
		}},
	}
	var workers backgroundWorkers
	workers.startDelivery(ctx, runtime, time.Millisecond)
	<-reporterStarted
	cancel()
	g.Expect(workers.wait(time.Second)).To(BeTrue())
	mu.Lock()
	defer mu.Unlock()
	g.Expect(strings.Join(order, ",")).To(Equal("notifier,listener,reporter"))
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
