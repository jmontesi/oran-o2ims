/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package jobhistory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

type catalogFunc func(context.Context, pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error)

func (f catalogFunc) Select(ctx context.Context, criteria pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	return f(ctx, criteria)
}

func TestReconcileAllProcessesAllPages(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	job1, job2 := testJob(uuid.New()), testJob(uuid.New())
	definitionID, typeID := uuid.New(), uuid.New()
	repository := &fakeRepository{pages: map[string]repo.Page[models.MeasurementJob]{
		"":       {Items: []models.MeasurementJob{job1}, Next: "page-2"},
		"page-2": {Items: []models.MeasurementJob{job2}},
	}}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(definitionID)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(typeID)},
	}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    catalog,
		Resolver:   resolver,
		Now:        func() time.Time { return fixedNow },
	}

	g.Expect(r.ReconcileAll(t.Context())).To(Succeed())
	g.Expect(repository.listJobsCalls).To(Equal([]repo.PageRequest{{}, {Next: "page-2"}}))
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(2))
	for _, m := range saved {
		g.Expect(m.TimeAdded).ToNot(BeNil())
		g.Expect(*m.TimeAdded).To(Equal([]time.Time{fixedNow}))
	}
}

func TestReconcileAllUsesOneObservationTime(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	definitionID, typeID := uuid.New(), uuid.New()
	repository := &fakeRepository{jobs: []models.MeasurementJob{testJob(uuid.New()), testJob(uuid.New())}}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(definitionID)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(typeID)},
	}}
	calls := 0
	r := &Reconciler{
		Repository: repository,
		Catalog:    catalog,
		Resolver:   resolver,
		Now: func() time.Time {
			calls++
			return fixedNow.Add(time.Duration(calls-1) * time.Second)
		},
	}

	g.Expect(r.ReconcileAll(t.Context())).To(Succeed())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(2))
	for _, m := range saved {
		g.Expect(m.TimeAdded).ToNot(BeNil())
		g.Expect(*m.TimeAdded).To(Equal([]time.Time{fixedNow}))
	}
}

func TestReconcileAllContinuesAfterJobFailure(t *testing.T) {
	g := NewWithT(t)
	first := testJob(uuid.New())
	first.Definition.MeasurementSelectionCriteria = pm.MeasurementSelectionCriteria{"measurementName": "fail"}
	second := testJob(uuid.New())
	definitionID, typeID := uuid.New(), uuid.New()
	repository := &fakeRepository{jobs: []models.MeasurementJob{first, second}}
	catalog := catalogFunc(func(_ context.Context, criteria pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
		if criteria["measurementName"] == "fail" {
			return nil, errors.New("catalog unavailable")
		}
		return []pmdictionary.Entry{testEntry(definitionID)}, nil
	})
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(typeID)},
	}}
	r := &Reconciler{Repository: repository, Catalog: catalog, Resolver: resolver}

	err := r.ReconcileAll(t.Context())
	g.Expect(err).To(HaveOccurred())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(1))
	g.Expect(saved[0].JobID).To(Equal(second.ID))
}

func TestReconcileAllRejectsRepeatedCursor(t *testing.T) {
	g := NewWithT(t)
	repository := &fakeRepository{pages: map[string]repo.Page[models.MeasurementJob]{
		"":       {Items: []models.MeasurementJob{testJob(uuid.New())}, Next: "repeat"},
		"repeat": {Items: []models.MeasurementJob{testJob(uuid.New())}, Next: "repeat"},
	}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
	}

	err := r.ReconcileAll(t.Context())
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("repeated"))
}

func TestReconcileAllStopsOnCancellation(t *testing.T) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	repository := &fakeRepository{}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
	}

	g.Expect(r.ReconcileAll(ctx)).To(Succeed())
	g.Expect(repository.listJobsCalls).To(BeEmpty())
}

type blockingRepository struct {
	*fakeRepository
	started chan struct{}
	block   chan struct{}
}

func (b *blockingRepository) ListJobs(
	ctx context.Context, request repo.PageRequest,
) (repo.Page[models.MeasurementJob], error) {
	close(b.started)
	<-b.block
	return b.fakeRepository.ListJobs(ctx, request)
}

func TestReconcileAllSerializesWithReconcileJob(t *testing.T) {
	g := NewWithT(t)
	job := testJob(uuid.New())
	repository := &blockingRepository{
		fakeRepository: &fakeRepository{jobs: []models.MeasurementJob{job}},
		started:        make(chan struct{}),
		block:          make(chan struct{}),
	}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
	}

	allDone := make(chan error, 1)
	go func() { allDone <- r.ReconcileAll(t.Context()) }()
	<-repository.started

	jobDone := make(chan error, 1)
	go func() { jobDone <- r.ReconcileJob(t.Context(), job) }()

	select {
	case err := <-jobDone:
		t.Fatalf("ReconcileJob completed while a full scan was in progress: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(repository.block)
	g.Expect(<-allDone).To(Succeed())
	g.Expect(<-jobDone).To(Succeed())
}

func TestWorkerStartRunsImmediatelyAndStops(t *testing.T) {
	called := make(chan struct{})
	repository := &fakeRepository{
		jobs:           []models.MeasurementJob{testJob(uuid.New())},
		listJobsCalled: called,
	}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
	}
	worker := &Worker{Reconciler: r}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		worker.Start(ctx, time.Hour)
		close(done)
	}()

	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not run immediately")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not stop")
	}
}
