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

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

type fakeCatalog struct {
	stubCatalog
	entries             []pmdictionary.Entry
	selectErr           error
	availability        map[string]pmdictionary.Availability
	availabilityErr     map[string]error
	availabilityLookups []string
}

func (f *fakeCatalog) Select(context.Context, pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	if f.selectErr != nil {
		return nil, f.selectErr
	}
	return f.entries, nil
}

func (f *fakeCatalog) CheckAvailability(
	_ context.Context, _ pmdictionary.Entry, collectingCluster string, _, _ time.Time,
) (pmdictionary.Availability, error) {
	f.availabilityLookups = append(f.availabilityLookups, collectingCluster)
	if err := f.availabilityErr[collectingCluster]; err != nil {
		return pmdictionary.Availability{}, err
	}
	return f.availability[collectingCluster], nil
}

type fakeResolver struct {
	targets map[uuid.UUID][]resolver.Target
	err     error
}

func (f *fakeResolver) Resolve(
	_ context.Context, _ *pm.ResourceScopeCriteria, entry pmdictionary.Entry,
) ([]resolver.Target, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.targets[entry.Definition.PerformanceMeasureDefinitionId], nil
}

type fakeEvaluator struct {
	result thanos.Result
	err    error
	calls  [][]thanos.Query
}

func (f *fakeEvaluator) Evaluate(
	_ context.Context, queries []thanos.Query, _ thanos.Window,
) (thanos.Result, error) {
	f.calls = append(f.calls, queries)
	if f.err != nil {
		return thanos.Result{}, f.err
	}
	return f.result, nil
}

func testEntry(definitionID uuid.UUID, name string) pmdictionary.Entry {
	return pmdictionary.Entry{
		Definition: common.MeasurementDefinition{
			PerformanceMeasureDefinitionId: definitionID,
			PerformanceMeasureId:           7,
			MeasurementName:                name,
		},
	}
}

func testTarget(objectID, typeID uuid.UUID, cluster string) resolver.Target {
	return resolver.Target{
		Object: pm.MeasuredResource{
			ObjectClass:  pm.ObjectClass("oran.o2ims.cluster.ClusterResource"),
			ObjectId:     objectID,
			ObjectTypeId: typeID,
		},
		CollectingCluster: cluster,
	}
}

func testJob(id uuid.UUID, state pm.JobState) models.MeasurementJob {
	return models.MeasurementJob{
		ID:    id,
		State: state,
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           60,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"},
		},
	}
}

func TestResolveJobsFiltersAndDeduplicates(t *testing.T) {
	active := testJob(uuid.New(), pm.ACTIVE)
	suspended := testJob(uuid.New(), pm.SUSPENDED)
	repository := &fakeRepository{jobs: []models.MeasurementJob{active, suspended}}
	engine := newSchedulerTestEngine(t, repository)
	criteria := []uuid.UUID{active.ID, active.ID, suspended.ID}
	sub := testSubscription(uuid.New())
	sub.Definition.SubscriptionCriteria.JobCriteria = &criteria

	jobs, err := engine.resolveJobs(context.Background(), sub)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != active.ID {
		t.Fatalf("jobs = %v, want only %s", jobs, active.ID)
	}

	criteria = append(criteria, uuid.New())
	sub.Definition.SubscriptionCriteria.JobCriteria = &criteria
	if _, err := engine.resolveJobs(context.Background(), sub); err == nil {
		t.Fatal("expected missing job error")
	}
}

func TestResolveJobsPagesAllJobs(t *testing.T) {
	first := testJob(uuid.New(), pm.ACTIVE)
	second := testJob(uuid.New(), pm.ACTIVE)
	suspended := testJob(uuid.New(), pm.SUSPENDED)
	repository := &fakeRepository{jobPages: map[string]repo.Page[models.MeasurementJob]{
		"":   {Items: []models.MeasurementJob{first}, Next: "p2"},
		"p2": {Items: []models.MeasurementJob{second, suspended}},
	}}
	engine := newSchedulerTestEngine(t, repository)
	jobs, err := engine.resolveJobs(context.Background(), testSubscription(uuid.New()))
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 || jobs[0].ID != first.ID || jobs[1].ID != second.ID {
		t.Fatalf("jobs = %v, want %s and %s", jobs, first.ID, second.ID)
	}
}

func TestBuildQueriesIntersectsCriteria(t *testing.T) {
	definitionA, definitionB := uuid.New(), uuid.New()
	typeA, typeB := uuid.New(), uuid.New()
	objectA, objectB := uuid.New(), uuid.New()
	job := testJob(uuid.New(), pm.ACTIVE)
	catalog := &fakeCatalog{
		entries: []pmdictionary.Entry{testEntry(definitionA, "a"), testEntry(definitionB, "b")},
		availability: map[string]pmdictionary.Availability{
			"cluster-a": {Advertised: true, Bindings: []pmdictionary.SourceBinding{{CollectingCluster: "cluster-a"}}},
			"cluster-b": {Advertised: true},
		},
	}
	resolverFake := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionA: {testTarget(objectA, typeA, "cluster-a"), testTarget(objectB, typeB, "cluster-b")},
		definitionB: {testTarget(uuid.New(), uuid.New(), "cluster-b")},
	}}
	engine := newSchedulerTestEngine(t, &fakeRepository{})
	engine.config.Catalog = catalog
	engine.config.Resolver = resolverFake

	measurementCriteria := []uuid.UUID{definitionA}
	resourceCriteria := []uuid.UUID{objectA}
	resourceTypeCriteria := []uuid.UUID{typeA}
	sub := testSubscription(uuid.New())
	sub.Definition.SubscriptionCriteria.MeasurementCriteria = &measurementCriteria
	sub.Definition.SubscriptionCriteria.ResourceCriteria = &resourceCriteria
	sub.Definition.SubscriptionCriteria.ResourceTypeCriteria = &resourceTypeCriteria

	batches, entries, err := engine.buildQueries(
		context.Background(), sub, []models.MeasurementJob{job}, time.Unix(1000, 0), 5*time.Minute,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(entries))
	}
	if len(batches) != 1 || len(batches[0].Queries) != 1 {
		t.Fatalf("batches = %v, want one query", batches)
	}
	query := batches[0].Queries[0]
	if query.Entry.Definition.PerformanceMeasureDefinitionId != definitionA {
		t.Fatalf("definition = %s, want %s", query.Entry.Definition.PerformanceMeasureDefinitionId, definitionA)
	}
	if query.Target.Object.ObjectId != objectA {
		t.Fatalf("object = %s, want %s", query.Target.Object.ObjectId, objectA)
	}
}

func TestBuildQueriesSkipsUnadvertisedAndKeepsUnavailable(t *testing.T) {
	definitionID := uuid.New()
	job := testJob(uuid.New(), pm.ACTIVE)
	catalog := &fakeCatalog{
		entries: []pmdictionary.Entry{testEntry(definitionID, "a")},
		availability: map[string]pmdictionary.Availability{
			"skip": {},
		},
		availabilityErr: map[string]error{
			"error": errors.New("thanos unavailable"),
		},
	}
	resolverFake := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {
			testTarget(uuid.New(), uuid.New(), "skip"),
			testTarget(uuid.New(), uuid.New(), "error"),
		},
	}}
	engine := newSchedulerTestEngine(t, &fakeRepository{})
	engine.config.Catalog = catalog
	engine.config.Resolver = resolverFake

	batches, _, err := engine.buildQueries(
		context.Background(), testSubscription(uuid.New()), []models.MeasurementJob{job}, time.Unix(1000, 0), 5*time.Minute,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 || len(batches[0].Queries) != 1 {
		t.Fatalf("batches = %v, want one query for the unavailable target", batches)
	}
	if got := batches[0].Queries[0].Target.CollectingCluster; got != "error" {
		t.Fatalf("collecting cluster = %s, want error", got)
	}
	if len(batches[0].Queries[0].Bindings) != 0 {
		t.Fatalf("bindings = %v, want empty", batches[0].Queries[0].Bindings)
	}
}

func TestBuildQueriesUsesJobWindowAndFloor(t *testing.T) {
	definitionID := uuid.New()
	job := testJob(uuid.New(), pm.ACTIVE)
	job.Definition.CollectionInterval = 60
	catalog := &fakeCatalog{
		entries: []pmdictionary.Entry{testEntry(definitionID, "a")},
		availability: map[string]pmdictionary.Availability{
			"cluster-a": {Advertised: true},
		},
	}
	resolverFake := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(uuid.New(), uuid.New(), "cluster-a")},
	}}
	engine := newSchedulerTestEngine(t, &fakeRepository{})
	engine.config.Catalog = catalog
	engine.config.Resolver = resolverFake
	now := time.Unix(1000, 0)

	batches, _, err := engine.buildQueries(
		context.Background(), testSubscription(uuid.New()), []models.MeasurementJob{job}, now, 5*time.Minute,
	)
	if err != nil {
		t.Fatal(err)
	}
	window := batches[0].Window
	if window.Step != time.Minute || window.IntervalFloor != 5*time.Minute {
		t.Fatalf("window step/floor = %s/%s", window.Step, window.IntervalFloor)
	}
	if !window.End.Equal(now) || !window.Start.Equal(now.Add(-5*time.Minute)) {
		t.Fatalf("window = %s..%s", window.Start, window.End)
	}
}

func TestEvaluateJobsAbortsOnError(t *testing.T) {
	failure := errors.New("evaluation failed")
	engine := newSchedulerTestEngine(t, &fakeRepository{})
	engine.config.Evaluator = &fakeEvaluator{err: failure}
	job := testJob(uuid.New(), pm.ACTIVE)
	batches := []jobQueries{{Job: job}}
	if _, err := engine.evaluateJobs(context.Background(), batches); !errors.Is(err, failure) {
		t.Fatalf("expected %v, got %v", failure, err)
	}
}
