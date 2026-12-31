/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

type fakeRepository struct {
	mu             sync.Mutex
	jobs           []models.MeasurementJob
	jobPages       map[string]repo.Page[models.MeasurementJob]
	subs           []models.PerformanceSubscription
	listSubErr     error
	updateJobCalls []models.MeasurementJob
	updateJobErr   error
}

func (f *fakeRepository) ListJobs(_ context.Context, request repo.PageRequest) (repo.Page[models.MeasurementJob], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.jobPages != nil {
		return f.jobPages[request.Next], nil
	}
	return repo.Page[models.MeasurementJob]{Items: append([]models.MeasurementJob(nil), f.jobs...)}, nil
}

func (f *fakeRepository) GetJob(_ context.Context, id uuid.UUID) (*models.MeasurementJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, job := range f.jobs {
		if job.ID == id {
			return &job, nil
		}
	}
	return nil, errors.New("job not found")
}

func (f *fakeRepository) ListSubscriptions(context.Context, repo.PageRequest) (repo.Page[models.PerformanceSubscription], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listSubErr != nil {
		return repo.Page[models.PerformanceSubscription]{}, f.listSubErr
	}
	return repo.Page[models.PerformanceSubscription]{Items: append([]models.PerformanceSubscription(nil), f.subs...)}, nil
}

func (f *fakeRepository) UpdateJob(_ context.Context, job models.MeasurementJob, _ ...int64) (*models.MeasurementJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateJobCalls = append(f.updateJobCalls, job)
	if f.updateJobErr != nil {
		return nil, f.updateJobErr
	}
	return &job, nil
}

func (f *fakeRepository) jobUpdates() []models.MeasurementJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]models.MeasurementJob(nil), f.updateJobCalls...)
}

func (f *fakeRepository) setSubs(subs ...models.PerformanceSubscription) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs = subs
}

func (f *fakeRepository) setListSubErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listSubErr = err
}

type fakeTicker struct {
	ch      chan time.Time
	stopped atomic.Bool
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{ch: make(chan time.Time, 1)}
}

func (f *fakeTicker) C() <-chan time.Time { return f.ch }
func (f *fakeTicker) Stop()               { f.stopped.Store(true) }

type stubCatalog struct{}

func (stubCatalog) ListDictionaries(context.Context) ([]common.PerformanceDictionary, error) {
	return nil, nil
}
func (stubCatalog) GetDictionary(context.Context, uuid.UUID) (common.PerformanceDictionary, error) {
	return common.PerformanceDictionary{}, nil
}
func (stubCatalog) GetDictionaryForType(context.Context, common.ObjectClass, uuid.UUID) (common.PerformanceDictionary, error) {
	return common.PerformanceDictionary{}, nil
}
func (stubCatalog) ListDefinitions(context.Context, uuid.UUID) ([]common.MeasurementDefinition, error) {
	return nil, nil
}
func (stubCatalog) Lookup(context.Context, uuid.UUID) (pmdictionary.Entry, error) {
	return pmdictionary.Entry{}, nil
}
func (stubCatalog) Select(context.Context, pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	return nil, nil
}
func (stubCatalog) CheckAvailability(context.Context, pmdictionary.Entry, string, time.Time, time.Time) (pmdictionary.Availability, error) {
	return pmdictionary.Availability{}, nil
}
func (stubCatalog) TierZeroJobs(context.Context) ([]models.MeasurementJob, error) {
	return nil, nil
}

type stubResolver struct{}

func (stubResolver) Resolve(context.Context, *pm.ResourceScopeCriteria, pmdictionary.Entry) ([]resolver.Target, error) {
	return nil, nil
}

type stubEvaluator struct{}

func (stubEvaluator) Evaluate(context.Context, []thanos.Query, thanos.Window) (thanos.Result, error) {
	return thanos.Result{}, nil
}

type stubDelivery struct{}

func (stubDelivery) Deliver(context.Context, pm.PerformanceMeasurementReport) error { return nil }

func testSubscription(id uuid.UUID) models.PerformanceSubscription {
	interval := 60
	return models.PerformanceSubscription{
		ID: id,
		Definition: pm.PerformanceSubscriptionData{
			ReportDeliveryMechanism: pm.NOTIFICATION,
			MeasurementReportingFrequency: pm.PerformanceReportingFrequency{
				SubscriptionMode: pm.SAMPLE,
				ReportInterval:   &interval,
			},
		},
	}
}

func newSchedulerTestEngine(t *testing.T, repository Repository) *Engine {
	t.Helper()
	engine, err := New(Config{
		Repository:            repository,
		Catalog:               stubCatalog{},
		Resolver:              stubResolver{},
		Evaluator:             stubEvaluator{},
		Delivery:              stubDelivery{},
		GlobalCloudID:         uuid.New(),
		EvaluationConcurrency: 1,
		Now:                   func() time.Time { return time.Unix(1000, 0).UTC() },
		CollectionInterval: func(context.Context) (time.Duration, error) {
			return 5 * time.Minute, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

func waitValue[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for value")
		var zero T
		return zero
	}
}

func waitDone(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start returned an error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not stop")
	}
}

func TestStartLoadsSubscriptionsAndTicksImmediately(t *testing.T) {
	sub := testSubscription(uuid.New())
	repository := &fakeRepository{subs: []models.PerformanceSubscription{sub}}
	engine := newSchedulerTestEngine(t, repository)
	tickers := make(chan *fakeTicker, 1)
	engine.newTicker = func(time.Duration) Ticker {
		ticker := newFakeTicker()
		tickers <- ticker
		return ticker
	}
	ticks := make(chan uuid.UUID, 1)
	engine.tick = func(_ context.Context, got models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		ticks <- got.ID
		return state, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()

	if got := waitValue(t, ticks); got != sub.ID {
		t.Fatalf("tick subscription = %s, want %s", got, sub.ID)
	}
	ticker := waitValue(t, tickers)
	cancel()
	waitDone(t, done)
	if !ticker.stopped.Load() {
		t.Fatal("ticker was not stopped")
	}
}

func TestStartFailureCanBeRetried(t *testing.T) {
	failure := errors.New("list failed")
	repository := &fakeRepository{listSubErr: failure}
	engine := newSchedulerTestEngine(t, repository)
	if err := engine.Start(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("expected %v, got %v", failure, err)
	}

	sub := testSubscription(uuid.New())
	repository.setSubs(sub)
	repository.setListSubErr(nil)
	ticks := make(chan uuid.UUID, 1)
	engine.tick = func(_ context.Context, got models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		ticks <- got.ID
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	if got := waitValue(t, ticks); got != sub.ID {
		t.Fatalf("tick subscription = %s, want %s", got, sub.ID)
	}
	cancel()
	waitDone(t, done)
}

func TestStartRejectsConcurrentSecondStart(t *testing.T) {
	sub := testSubscription(uuid.New())
	repository := &fakeRepository{subs: []models.PerformanceSubscription{sub}}
	engine := newSchedulerTestEngine(t, repository)
	entered := make(chan struct{})
	release := make(chan struct{})
	engine.tick = func(_ context.Context, _ models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		close(entered)
		<-release
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	<-entered
	if err := engine.Start(ctx); !errors.Is(err, ErrAlreadyStarted) {
		t.Fatalf("expected ErrAlreadyStarted, got %v", err)
	}
	close(release)
	cancel()
	waitDone(t, done)
}

func TestSyncBeforeStartWinsOverDatabase(t *testing.T) {
	id := uuid.New()
	dbSub := testSubscription(id)
	dbSub.Definition.Callback = "https://db.example/callback"
	pending := testSubscription(id)
	pending.Definition.Callback = "https://pending.example/callback"
	repository := &fakeRepository{subs: []models.PerformanceSubscription{dbSub}}
	engine := newSchedulerTestEngine(t, repository)
	if err := engine.SyncSubscription(context.Background(), pending); err != nil {
		t.Fatal(err)
	}
	ticks := make(chan models.PerformanceSubscription, 1)
	engine.tick = func(_ context.Context, got models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		ticks <- got
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	if got := waitValue(t, ticks); got.Definition.Callback != pending.Definition.Callback {
		t.Fatalf("callback = %s, want %s", got.Definition.Callback, pending.Definition.Callback)
	}
	cancel()
	waitDone(t, done)
}

func TestSyncAfterStartReplacesRunner(t *testing.T) {
	repository := &fakeRepository{}
	engine := newSchedulerTestEngine(t, repository)
	tickers := make(chan *fakeTicker, 2)
	engine.newTicker = func(time.Duration) Ticker {
		ticker := newFakeTicker()
		tickers <- ticker
		return ticker
	}
	ticks := make(chan models.PerformanceSubscription, 2)
	engine.tick = func(_ context.Context, got models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		ticks <- got
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()

	id := uuid.New()
	first := testSubscription(id)
	first.Definition.Callback = "https://first.example/callback"
	if err := engine.SyncSubscription(ctx, first); err != nil {
		t.Fatal(err)
	}
	waitValue(t, ticks)
	firstTicker := waitValue(t, tickers)

	second := testSubscription(id)
	second.Definition.Callback = "https://second.example/callback"
	if err := engine.SyncSubscription(ctx, second); err != nil {
		t.Fatal(err)
	}
	if got := waitValue(t, ticks); got.Definition.Callback != second.Definition.Callback {
		t.Fatalf("callback = %s, want %s", got.Definition.Callback, second.Definition.Callback)
	}
	waitValue(t, tickers)
	if !firstTicker.stopped.Load() {
		t.Fatal("replaced ticker was not stopped")
	}
	cancel()
	waitDone(t, done)
}

func TestRemoveBeforeStartLeavesTombstone(t *testing.T) {
	sub := testSubscription(uuid.New())
	repository := &fakeRepository{subs: []models.PerformanceSubscription{sub}}
	engine := newSchedulerTestEngine(t, repository)
	if err := engine.RemoveSubscription(context.Background(), sub.ID); err != nil {
		t.Fatal(err)
	}
	ticks := make(chan uuid.UUID, 1)
	engine.tick = func(_ context.Context, got models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		ticks <- got.ID
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	select {
	case id := <-ticks:
		t.Fatalf("removed subscription %s was started", id)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	waitDone(t, done)
}

func TestRemoveAfterStartStopsRunner(t *testing.T) {
	sub := testSubscription(uuid.New())
	repository := &fakeRepository{subs: []models.PerformanceSubscription{sub}}
	engine := newSchedulerTestEngine(t, repository)
	tickers := make(chan *fakeTicker, 1)
	engine.newTicker = func(time.Duration) Ticker {
		ticker := newFakeTicker()
		tickers <- ticker
		return ticker
	}
	engine.tick = func(_ context.Context, _ models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	ticker := waitValue(t, tickers)
	if err := engine.RemoveSubscription(ctx, sub.ID); err != nil {
		t.Fatal(err)
	}
	if !ticker.stopped.Load() {
		t.Fatal("ticker was not stopped")
	}
	cancel()
	waitDone(t, done)
}

func TestNonNotificationSubscriptionsAreRejected(t *testing.T) {
	engine := newSchedulerTestEngine(t, &fakeRepository{})
	sub := testSubscription(uuid.New())
	sub.Definition.ReportDeliveryMechanism = pm.ReportDeliveryMechanism("FILE")
	if err := engine.SyncSubscription(context.Background(), sub); err == nil {
		t.Fatal("expected non-NOTIFICATION subscription to be rejected")
	}

	repository := &fakeRepository{subs: []models.PerformanceSubscription{sub}}
	engine = newSchedulerTestEngine(t, repository)
	tickers := make(chan *fakeTicker, 1)
	engine.newTicker = func(time.Duration) Ticker {
		ticker := newFakeTicker()
		tickers <- ticker
		return ticker
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	select {
	case <-tickers:
		t.Fatal("non-NOTIFICATION subscription was started")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	waitDone(t, done)
}

func intPtr(v int) *int { return &v }

func TestEffectiveIntervalFallsBackAndClamps(t *testing.T) {
	cases := []struct {
		name     string
		floor    time.Duration
		report   *int
		expected time.Duration
	}{
		{"nil uses floor", 5 * time.Minute, nil, 5 * time.Minute},
		{"zero uses floor", 5 * time.Minute, intPtr(0), 5 * time.Minute},
		{"below floor clamps", 5 * time.Minute, intPtr(60), 5 * time.Minute},
		{"above floor preserved", 5 * time.Minute, intPtr(600), 10 * time.Minute},
		{
			"overflow saturates",
			5 * time.Minute,
			intPtr(int(int64(1<<63-1)/int64(time.Second)) + 1),
			time.Duration(1<<63 - 1),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newSchedulerTestEngine(t, &fakeRepository{})
			engine.config.CollectionInterval = func(context.Context) (time.Duration, error) {
				return tc.floor, nil
			}
			sub := testSubscription(uuid.New())
			sub.Definition.MeasurementReportingFrequency.ReportInterval = tc.report
			if got := engine.effectiveInterval(context.Background(), sub); got != tc.expected {
				t.Fatalf("interval = %s, want %s", got, tc.expected)
			}
		})
	}

	engine := newSchedulerTestEngine(t, &fakeRepository{})
	engine.config.CollectionInterval = func(context.Context) (time.Duration, error) {
		return 0, nil
	}
	sub := testSubscription(uuid.New())
	if got := engine.effectiveInterval(context.Background(), sub); got != serviceconfig.DefaultIntervalFloor {
		t.Fatalf("interval = %s, want %s", got, serviceconfig.DefaultIntervalFloor)
	}
}

func TestEffectiveIntervalWarnsOnNonPositiveFloor(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, floor := range []time.Duration{0, -time.Minute} {
		logs.Reset()
		engine := newSchedulerTestEngine(t, &fakeRepository{})
		engine.config.CollectionInterval = func(context.Context) (time.Duration, error) {
			return floor, nil
		}
		engine.effectiveInterval(context.Background(), testSubscription(uuid.New()))
		if !strings.Contains(logs.String(), "ACM collection interval is not positive") {
			t.Fatalf("floor %s: expected warning, got logs %q", floor, logs.String())
		}
	}
}

func TestLimiterBoundsConcurrentTicks(t *testing.T) {
	var active atomic.Int32
	var maximum atomic.Int32
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	repository := &fakeRepository{subs: []models.PerformanceSubscription{
		testSubscription(uuid.New()), testSubscription(uuid.New()), testSubscription(uuid.New()),
	}}
	engine := newSchedulerTestEngine(t, repository)
	engine.tick = func(_ context.Context, _ models.PerformanceSubscription, state map[SeriesKey]SeriesState) (map[SeriesKey]SeriesState, error) {
		current := active.Add(1)
		for {
			previous := maximum.Load()
			if current <= previous || maximum.CompareAndSwap(previous, current) {
				break
			}
		}
		started <- struct{}{}
		<-release
		active.Add(-1)
		return state, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- engine.Start(ctx) }()
	<-started
	close(release)
	<-started
	<-started
	cancel()
	waitDone(t, done)
	if got := maximum.Load(); got != 1 {
		t.Fatalf("maximum concurrent ticks = %d, want 1", got)
	}
}
