/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package jobhistory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

type fakeRepository struct {
	mu             sync.Mutex
	job            *models.MeasurementJob
	jobs           []models.MeasurementJob
	pages          map[string]repo.Page[models.MeasurementJob]
	history        map[uuid.UUID][]models.CollectedMeasurement
	saved          []models.CollectedMeasurement
	listJobsCalls  []repo.PageRequest
	listJobsErr    error
	listJobsCalled chan struct{}
	historyErr     error
	saveErr        error
}

func (f *fakeRepository) ListJobs(_ context.Context, request repo.PageRequest) (repo.Page[models.MeasurementJob], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listJobsCalls = append(f.listJobsCalls, request)
	if f.listJobsCalled != nil {
		select {
		case <-f.listJobsCalled:
		default:
			close(f.listJobsCalled)
		}
	}
	if f.listJobsErr != nil {
		return repo.Page[models.MeasurementJob]{}, f.listJobsErr
	}
	if f.pages != nil {
		return f.pages[request.Next], nil
	}
	return repo.Page[models.MeasurementJob]{Items: f.jobs}, nil
}

func (f *fakeRepository) GetJob(_ context.Context, id uuid.UUID) (*models.MeasurementJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.job != nil && f.job.ID == id {
		return f.job, nil
	}
	for _, job := range f.jobs {
		if job.ID == id {
			return &job, nil
		}
	}
	for _, page := range f.pages {
		for _, job := range page.Items {
			if job.ID == id {
				return &job, nil
			}
		}
	}
	return nil, svcutils.ErrNotFound
}

func (f *fakeRepository) ListCollectedMeasurements(_ context.Context, jobID uuid.UUID) ([]models.CollectedMeasurement, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.historyErr != nil {
		return nil, f.historyErr
	}
	return append([]models.CollectedMeasurement(nil), f.history[jobID]...), nil
}

func (f *fakeRepository) SaveCollectedMeasurement(_ context.Context, m models.CollectedMeasurement) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return f.saveErr
	}
	f.saved = append(f.saved, m)
	return nil
}

func (f *fakeRepository) savedMeasurements() []models.CollectedMeasurement {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]models.CollectedMeasurement(nil), f.saved...)
}

type fakeCatalog struct {
	entries  []pmdictionary.Entry
	err      error
	criteria []pm.MeasurementSelectionCriteria
}

func (f *fakeCatalog) Select(_ context.Context, criteria pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	f.criteria = append(f.criteria, criteria)
	if f.err != nil {
		return nil, f.err
	}
	return f.entries, nil
}

type fakeResolver struct {
	targets map[uuid.UUID][]resolver.Target
	errs    map[uuid.UUID]error
	calls   []uuid.UUID
}

func (f *fakeResolver) Resolve(_ context.Context, _ *pm.ResourceScopeCriteria, entry pmdictionary.Entry) ([]resolver.Target, error) {
	id := entry.Definition.PerformanceMeasureDefinitionId
	f.calls = append(f.calls, id)
	if err := f.errs[id]; err != nil {
		return nil, err
	}
	return f.targets[id], nil
}

func testEntry(id uuid.UUID) pmdictionary.Entry {
	return pmdictionary.Entry{
		Definition: common.MeasurementDefinition{PerformanceMeasureDefinitionId: id},
	}
}

func testTarget(typeID uuid.UUID) resolver.Target {
	return resolver.Target{Object: pm.MeasuredResource{ObjectTypeId: typeID}}
}

func testJob(id uuid.UUID) models.MeasurementJob {
	return models.MeasurementJob{
		ID: id,
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           300,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"},
		},
		State:  pm.ACTIVE,
		Status: pm.RUNNING,
	}
}

func historyEntry(jobID, typeID, definitionID uuid.UUID, active bool, added, deleted []time.Time) models.CollectedMeasurement {
	m := models.CollectedMeasurement{
		JobID: jobID,
		CollectedMeasurement: pm.CollectedMeasurement{
			ObjectTypeId:                       typeID,
			PerformanceMeasurementDefinitionId: definitionID,
			IsCurrentlyMeasured:                active,
		},
	}
	if len(added) > 0 {
		m.TimeAdded = &added
	}
	if len(deleted) > 0 {
		m.TimeDeleted = &deleted
	}
	return m
}

func savedByKey(saved []models.CollectedMeasurement) map[uuid.UUID]models.CollectedMeasurement {
	out := make(map[uuid.UUID]models.CollectedMeasurement, len(saved))
	for _, m := range saved {
		out[m.PerformanceMeasurementDefinitionId] = m
	}
	return out
}

func TestReconcileJobAddsDesiredPairs(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{jobs: []models.MeasurementJob{testJob(jobID)}}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(definitionID)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(typeID), testTarget(typeID)},
	}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    catalog,
		Resolver:   resolver,
		Now:        func() time.Time { return fixedNow },
	}

	g.Expect(r.ReconcileJob(t.Context(), testJob(jobID))).To(Succeed())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(1))
	g.Expect(saved[0].JobID).To(Equal(jobID))
	g.Expect(saved[0].ObjectTypeId).To(Equal(typeID))
	g.Expect(saved[0].PerformanceMeasurementDefinitionId).To(Equal(definitionID))
	g.Expect(saved[0].IsCurrentlyMeasured).To(BeTrue())
	g.Expect(saved[0].TimeAdded).ToNot(BeNil())
	g.Expect(*saved[0].TimeAdded).To(Equal([]time.Time{fixedNow}))
}

func TestReconcileJobKeepsObjectTypesDistinct(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	jobID, firstType, secondType, definitionID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{jobs: []models.MeasurementJob{testJob(jobID)}}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(definitionID)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(firstType), testTarget(secondType)},
	}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    catalog,
		Resolver:   resolver,
		Now:        func() time.Time { return fixedNow },
	}

	g.Expect(r.ReconcileJob(t.Context(), testJob(jobID))).To(Succeed())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(2))
	byType := make(map[uuid.UUID]models.CollectedMeasurement, len(saved))
	for _, m := range saved {
		g.Expect(m.PerformanceMeasurementDefinitionId).To(Equal(definitionID))
		g.Expect(m.IsCurrentlyMeasured).To(BeTrue())
		byType[m.ObjectTypeId] = m
	}
	g.Expect(byType).To(HaveKey(firstType))
	g.Expect(byType).To(HaveKey(secondType))
}

func TestReconcileJobRemovesAndReinstatesPairs(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	jobID := uuid.New()
	typeA, typeB, typeC := uuid.New(), uuid.New(), uuid.New()
	defA, defB, defC := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{
		jobs: []models.MeasurementJob{testJob(jobID)},
		history: map[uuid.UUID][]models.CollectedMeasurement{
			jobID: {
				historyEntry(jobID, typeA, defA, true, []time.Time{time.Unix(100, 0)}, nil),
				historyEntry(jobID, typeB, defB, false, []time.Time{time.Unix(100, 0)}, []time.Time{time.Unix(200, 0)}),
			},
		},
	}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(defB), testEntry(defC)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		defB: {testTarget(typeB)},
		defC: {testTarget(typeC)},
	}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    catalog,
		Resolver:   resolver,
		Now:        func() time.Time { return fixedNow },
	}

	g.Expect(r.ReconcileJob(t.Context(), testJob(jobID))).To(Succeed())
	saved := savedByKey(repository.savedMeasurements())
	g.Expect(saved).To(HaveLen(3))
	g.Expect(saved[defA].IsCurrentlyMeasured).To(BeFalse())
	g.Expect(saved[defA].TimeDeleted).ToNot(BeNil())
	g.Expect(*saved[defA].TimeDeleted).To(Equal([]time.Time{fixedNow}))
	for _, id := range []uuid.UUID{defB, defC} {
		g.Expect(saved[id].IsCurrentlyMeasured).To(BeTrue())
		g.Expect(saved[id].TimeAdded).ToNot(BeNil())
		g.Expect(*saved[id].TimeAdded).To(Equal([]time.Time{fixedNow}))
	}
}

func TestReconcileJobUnchangedPairsWriteNothing(t *testing.T) {
	g := NewWithT(t)
	jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{
		jobs: []models.MeasurementJob{testJob(jobID)},
		history: map[uuid.UUID][]models.CollectedMeasurement{
			jobID: {historyEntry(jobID, typeID, definitionID, true, []time.Time{time.Unix(100, 0)}, nil)},
		},
	}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(definitionID)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(typeID)},
	}}
	r := &Reconciler{Repository: repository, Catalog: catalog, Resolver: resolver}

	g.Expect(r.ReconcileJob(t.Context(), testJob(jobID))).To(Succeed())
	g.Expect(repository.savedMeasurements()).To(BeEmpty())
}

func TestReconcileJobResolutionFailureWritesNothing(t *testing.T) {
	g := NewWithT(t)
	jobID := uuid.New()
	firstID, secondID := uuid.New(), uuid.New()
	existingType, existingDefinition := uuid.New(), uuid.New()
	failure := errors.New("resolver failed")
	repository := &fakeRepository{
		jobs: []models.MeasurementJob{testJob(jobID)},
		history: map[uuid.UUID][]models.CollectedMeasurement{
			jobID: {historyEntry(jobID, existingType, existingDefinition, true, []time.Time{time.Unix(100, 0)}, nil)},
		},
	}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(firstID), testEntry(secondID)}}
	resolver := &fakeResolver{
		targets: map[uuid.UUID][]resolver.Target{firstID: {testTarget(uuid.New())}},
		errs:    map[uuid.UUID]error{secondID: failure},
	}
	r := &Reconciler{Repository: repository, Catalog: catalog, Resolver: resolver}

	err := r.ReconcileJob(t.Context(), testJob(jobID))
	g.Expect(err).To(HaveOccurred())
	g.Expect(errors.Is(err, failure)).To(BeTrue())
	g.Expect(repository.savedMeasurements()).To(BeEmpty())

	catalogFailure := errors.New("catalog failed")
	r.Catalog = &fakeCatalog{err: catalogFailure}
	err = r.ReconcileJob(t.Context(), testJob(jobID))
	g.Expect(err).To(HaveOccurred())
	g.Expect(errors.Is(err, catalogFailure)).To(BeTrue())
	g.Expect(repository.savedMeasurements()).To(BeEmpty())
}

func TestReconcileJobEmptyResolutionClosesActivePairs(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{
		jobs: []models.MeasurementJob{testJob(jobID)},
		history: map[uuid.UUID][]models.CollectedMeasurement{
			jobID: {historyEntry(jobID, typeID, definitionID, true, []time.Time{time.Unix(100, 0)}, nil)},
		},
	}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
		Now:        func() time.Time { return fixedNow },
	}

	g.Expect(r.ReconcileJob(t.Context(), testJob(jobID))).To(Succeed())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(1))
	g.Expect(saved[0].IsCurrentlyMeasured).To(BeFalse())
	g.Expect(saved[0].TimeDeleted).ToNot(BeNil())
	g.Expect(*saved[0].TimeDeleted).To(Equal([]time.Time{fixedNow}))
}

func TestReconcileJobLifecycleStates(t *testing.T) {
	stopped := time.Unix(500, 0).UTC()
	for _, state := range []pm.JobState{pm.SUSPENDED, pm.DEPRECATED} {
		t.Run(string(state), func(t *testing.T) {
			g := NewWithT(t)
			jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
			repository := &fakeRepository{history: map[uuid.UUID][]models.CollectedMeasurement{
				jobID: {historyEntry(jobID, typeID, definitionID, true, []time.Time{time.Unix(100, 0)}, nil)},
			}}
			catalog := &fakeCatalog{err: errors.New("must not be called")}
			resolver := &fakeResolver{errs: map[uuid.UUID]error{definitionID: errors.New("must not be called")}}
			r := &Reconciler{
				Repository: repository,
				Catalog:    catalog,
				Resolver:   resolver,
				Now:        func() time.Time { return time.Unix(1000, 0).UTC() },
			}
			job := testJob(jobID)
			job.State = state
			job.LastActiveAt = &stopped
			repository.job = &job

			g.Expect(r.ReconcileJob(t.Context(), job)).To(Succeed())
			saved := repository.savedMeasurements()
			g.Expect(saved).To(HaveLen(1))
			g.Expect(saved[0].IsCurrentlyMeasured).To(BeFalse())
			g.Expect(saved[0].TimeDeleted).ToNot(BeNil())
			g.Expect(*saved[0].TimeDeleted).To(Equal([]time.Time{stopped}))
			g.Expect(catalog.criteria).To(BeEmpty())
			g.Expect(resolver.calls).To(BeEmpty())
		})
	}
}

func TestReconcileJobLifecycleWithoutStopTimeUsesObservationTime(t *testing.T) {
	g := NewWithT(t)
	fixedNow := time.Unix(1000, 0).UTC()
	jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{
		jobs: []models.MeasurementJob{testJob(jobID)},
		history: map[uuid.UUID][]models.CollectedMeasurement{
			jobID: {historyEntry(jobID, typeID, definitionID, true, []time.Time{time.Unix(100, 0)}, nil)},
		},
	}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
		Now:        func() time.Time { return fixedNow },
	}
	job := testJob(jobID)
	job.State = pm.SUSPENDED
	repository.job = &job

	g.Expect(r.ReconcileJob(t.Context(), job)).To(Succeed())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(1))
	g.Expect(*saved[0].TimeDeleted).To(Equal([]time.Time{fixedNow}))
}

func TestReconcileJobLifecycleClosureAfterLaterAddition(t *testing.T) {
	g := NewWithT(t)
	stopped := time.Unix(500, 0).UTC()
	lateAddition := stopped.Add(time.Second)
	observed := lateAddition.Add(time.Second)
	jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{history: map[uuid.UUID][]models.CollectedMeasurement{
		jobID: {historyEntry(jobID, typeID, definitionID, true, []time.Time{lateAddition}, nil)},
	}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    &fakeCatalog{},
		Resolver:   &fakeResolver{},
		Now:        func() time.Time { return observed },
	}
	job := testJob(jobID)
	job.State = pm.SUSPENDED
	job.LastActiveAt = &stopped
	repository.job = &job

	g.Expect(r.ReconcileJob(t.Context(), job)).To(Succeed())
	saved := repository.savedMeasurements()
	g.Expect(saved).To(HaveLen(1))
	g.Expect(saved[0].IsCurrentlyMeasured).To(BeFalse())
	g.Expect(saved[0].TimeDeleted).ToNot(BeNil())
	g.Expect(*saved[0].TimeDeleted).To(Equal([]time.Time{observed}))
}

func TestReconcileJobRejectsInvalidPairs(t *testing.T) {
	g := NewWithT(t)
	jobID := uuid.New()
	repository := &fakeRepository{jobs: []models.MeasurementJob{testJob(jobID)}}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(uuid.Nil)}}
	r := &Reconciler{
		Repository: repository,
		Catalog:    catalog,
		Resolver:   &fakeResolver{},
	}

	err := r.ReconcileJob(t.Context(), testJob(jobID))
	g.Expect(err).To(HaveOccurred())
	g.Expect(repository.savedMeasurements()).To(BeEmpty())

	catalog = &fakeCatalog{entries: []pmdictionary.Entry{testEntry(uuid.New())}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		catalog.entries[0].Definition.PerformanceMeasureDefinitionId: {testTarget(uuid.Nil)},
	}}
	r.Catalog = catalog
	r.Resolver = resolver
	err = r.ReconcileJob(t.Context(), testJob(jobID))
	g.Expect(err).To(HaveOccurred())
	g.Expect(repository.savedMeasurements()).To(BeEmpty())
}

func TestReconcileJobReturnsSaveError(t *testing.T) {
	g := NewWithT(t)
	failure := errors.New("save failed")
	jobID, typeID, definitionID := uuid.New(), uuid.New(), uuid.New()
	repository := &fakeRepository{
		jobs:    []models.MeasurementJob{testJob(jobID)},
		saveErr: failure,
	}
	catalog := &fakeCatalog{entries: []pmdictionary.Entry{testEntry(definitionID)}}
	resolver := &fakeResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {testTarget(typeID)},
	}}
	r := &Reconciler{Repository: repository, Catalog: catalog, Resolver: resolver}

	err := r.ReconcileJob(t.Context(), testJob(jobID))
	g.Expect(err).To(HaveOccurred())
	g.Expect(errors.Is(err, failure)).To(BeTrue())
}
