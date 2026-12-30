/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

type recordingDelivery struct {
	reports []pm.PerformanceMeasurementReport
	err     error
}

func (d *recordingDelivery) Deliver(_ context.Context, report pm.PerformanceMeasurementReport) error {
	d.reports = append(d.reports, report)
	return d.err
}

func newRunTestEngine(
	t *testing.T,
	repository Repository,
	catalog pmdictionary.Catalog,
	resolverFake resolver.ScopeResolver,
	evaluator thanos.Evaluator,
	delivery Delivery,
) *Engine {
	t.Helper()
	engine := newSchedulerTestEngine(t, repository)
	engine.config.Catalog = catalog
	engine.config.Resolver = resolverFake
	engine.config.Evaluator = evaluator
	engine.config.Delivery = delivery
	return engine
}

func runTestJob() (models.MeasurementJob, pmdictionary.Entry, resolver.Target, models.PerformanceSubscription) {
	job := testJob(uuid.New(), pm.ACTIVE)
	job.Status = pm.DEGRADED
	job.Version = 3
	job.Definition.CollectionInterval = 60
	job.Definition.ConsumerPerformanceJobId = stringPtr("job-consumer")
	definitionID := uuid.New()
	entry := testEntry(definitionID, "cpu")
	target := testTarget(uuid.New(), uuid.New(), "cluster-a")
	sub := testSubscription(uuid.New())
	criteria := []uuid.UUID{job.ID}
	sub.Definition.SubscriptionCriteria.JobCriteria = &criteria
	return job, entry, target, sub
}

func runTestCatalog(entry pmdictionary.Entry) *fakeCatalog {
	return &fakeCatalog{
		entries: []pmdictionary.Entry{entry},
		availability: map[string]pmdictionary.Availability{
			"cluster-a": {Advertised: true},
		},
	}
}

func runTestEvaluator(target resolver.Target, definitionID uuid.UUID, now time.Time) *fakeEvaluator {
	return &fakeEvaluator{result: thanos.Result{
		Samples: []thanos.EvaluatedSample{{
			Object:         target.Object,
			DefinitionID:   definitionID,
			EvaluationTime: now,
			Value:          42,
		}},
		Health: thanos.Running,
	}}
}

func TestRunTickDeliversAndUpdatesState(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	job, entry, target, sub := runTestJob()
	definitionID := entry.Definition.PerformanceMeasureDefinitionId
	repository := &fakeRepository{jobs: []models.MeasurementJob{job}}
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, repository, runTestCatalog(entry),
		&fakeResolver{targets: map[uuid.UUID][]resolver.Target{definitionID: {target}}},
		runTestEvaluator(target, definitionID, now), delivery)

	next, err := engine.runTick(context.Background(), sub, map[SeriesKey]SeriesState{})
	if err != nil {
		t.Fatal(err)
	}
	if len(delivery.reports) != 1 {
		t.Fatalf("reports = %d, want 1", len(delivery.reports))
	}
	value := reportValue(t, delivery.reports[0])
	if sampleValue(t, value.Value) != 42 {
		t.Fatalf("value = %v, want 42", sampleValue(t, value.Value))
	}
	key := NewSeriesKey(sub.ID, job.ID, thanos.EvaluatedSample{
		Object: target.Object, DefinitionID: definitionID, EvaluationTime: now, Value: 42,
	})
	if next[key].LastReportedSample.Value != 42 {
		t.Fatalf("last reported sample = %v, want 42", next[key].LastReportedSample.Value)
	}
	updates := repository.jobUpdates()
	if len(updates) != 1 || updates[0].Status != pm.RUNNING {
		t.Fatalf("updates = %+v, want RUNNING", updates)
	}
}

func TestRunTickEmptyMatchDoesNothing(t *testing.T) {
	repository := &fakeRepository{}
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, repository, &fakeCatalog{}, &fakeResolver{}, &fakeEvaluator{}, delivery)
	state := map[SeriesKey]SeriesState{}
	next, err := engine.runTick(context.Background(), testSubscription(uuid.New()), state)
	if err != nil {
		t.Fatal(err)
	}
	if len(delivery.reports) != 0 {
		t.Fatalf("reports = %d, want 0", len(delivery.reports))
	}
	if len(repository.jobUpdates()) != 0 {
		t.Fatalf("updates = %d, want 0", len(repository.jobUpdates()))
	}
	if len(next) != 0 {
		t.Fatalf("state = %v, want empty", next)
	}
}

func TestRunTickAvailabilityFailureEmitsDataUnavailable(t *testing.T) {
	job, entry, target, sub := runTestJob()
	definitionID := entry.Definition.PerformanceMeasureDefinitionId
	catalog := runTestCatalog(entry)
	catalog.availabilityErr = map[string]error{"cluster-a": errors.New("thanos unavailable")}
	evaluator := &fakeEvaluator{result: thanos.Result{
		Unavailable: []thanos.Missing{{
			Object:       target.Object,
			DefinitionID: &definitionID,
			Reason:       "DATA_UNAVAILABLE",
		}},
		Health: thanos.Failed,
	}}
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, &fakeRepository{jobs: []models.MeasurementJob{job}}, catalog,
		&fakeResolver{targets: map[uuid.UUID][]resolver.Target{definitionID: {target}}}, evaluator, delivery)

	_, err := engine.runTick(context.Background(), sub, map[SeriesKey]SeriesState{})
	if err != nil {
		t.Fatal(err)
	}
	if len(delivery.reports) != 1 {
		t.Fatalf("reports = %d, want 1", len(delivery.reports))
	}
	value := reportValue(t, delivery.reports[0])
	if value.Extensions == nil || value.Extensions.DataStatus == nil ||
		*value.Extensions.DataStatus != pm.DATAUNAVAILABLE {
		t.Fatalf("extensions = %+v", value.Extensions)
	}
	if value.Extensions.UnavailableScope == nil ||
		*value.Extensions.UnavailableScope != pm.MeasurementValueExtensionsUnavailableScopeMEASURE {
		t.Fatalf("scope = %v", value.Extensions.UnavailableScope)
	}
}

func TestRunTickDiscoveryFailureWritesNothing(t *testing.T) {
	job, entry, _, sub := runTestJob()
	failure := errors.New("catalog failed")
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{entry}, selectErr: failure}
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, &fakeRepository{jobs: []models.MeasurementJob{job}}, catalog,
		&fakeResolver{}, &fakeEvaluator{}, delivery)
	state := map[SeriesKey]SeriesState{}
	next, err := engine.runTick(context.Background(), sub, state)
	if !errors.Is(err, failure) {
		t.Fatalf("expected %v, got %v", failure, err)
	}
	if len(delivery.reports) != 0 {
		t.Fatalf("reports = %d, want 0", len(delivery.reports))
	}
	if len(next) != 0 {
		t.Fatalf("state changed: %+v", next)
	}
}

func TestRunTickDeliveryFailureReturnsOldState(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	job, entry, target, sub := runTestJob()
	definitionID := entry.Definition.PerformanceMeasureDefinitionId
	failure := errors.New("delivery failed")
	delivery := &recordingDelivery{err: failure}
	engine := newRunTestEngine(t, &fakeRepository{jobs: []models.MeasurementJob{job}},
		runTestCatalog(entry),
		&fakeResolver{targets: map[uuid.UUID][]resolver.Target{definitionID: {target}}},
		runTestEvaluator(target, definitionID, now), delivery)
	state := map[SeriesKey]SeriesState{}
	next, err := engine.runTick(context.Background(), sub, state)
	if !errors.Is(err, failure) {
		t.Fatalf("expected %v, got %v", failure, err)
	}
	if len(next) != 0 {
		t.Fatalf("state changed: %+v", next)
	}
}

func TestRunTickStatusFailureDoesNotBlockDelivery(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	job, entry, target, sub := runTestJob()
	definitionID := entry.Definition.PerformanceMeasureDefinitionId
	repository := &fakeRepository{jobs: []models.MeasurementJob{job}, updateJobErr: errors.New("stale")}
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, repository, runTestCatalog(entry),
		&fakeResolver{targets: map[uuid.UUID][]resolver.Target{definitionID: {target}}},
		runTestEvaluator(target, definitionID, now), delivery)
	if _, err := engine.runTick(context.Background(), sub, map[SeriesKey]SeriesState{}); err != nil {
		t.Fatal(err)
	}
	if len(delivery.reports) != 1 {
		t.Fatalf("reports = %d, want 1", len(delivery.reports))
	}
}

func TestRunTickDeduplicatesRepeatedEvaluation(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	job, entry, target, sub := runTestJob()
	definitionID := entry.Definition.PerformanceMeasureDefinitionId
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, &fakeRepository{jobs: []models.MeasurementJob{job}},
		runTestCatalog(entry),
		&fakeResolver{targets: map[uuid.UUID][]resolver.Target{definitionID: {target}}},
		runTestEvaluator(target, definitionID, now), delivery)
	state, err := engine.runTick(context.Background(), sub, map[SeriesKey]SeriesState{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.runTick(context.Background(), sub, state); err != nil {
		t.Fatal(err)
	}
	if len(delivery.reports) != 1 {
		t.Fatalf("reports = %d, want 1", len(delivery.reports))
	}
}

func TestRunTickCancellationStopsBeforeDelivery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	delivery := &recordingDelivery{}
	engine := newRunTestEngine(t, &fakeRepository{}, &fakeCatalog{}, &fakeResolver{}, &fakeEvaluator{}, delivery)
	_, err := engine.runTick(ctx, testSubscription(uuid.New()), map[SeriesKey]SeriesState{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if len(delivery.reports) != 0 {
		t.Fatalf("reports = %d, want 0", len(delivery.reports))
	}
}
