/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/jobhistory"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

type historyCatalog struct {
	entries []pmdictionary.Entry
	err     error
}

func (f *historyCatalog) Select(context.Context, pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.entries, nil
}

type historyResolver struct {
	targets map[uuid.UUID][]resolver.Target
	err     error
}

func (f *historyResolver) Resolve(_ context.Context, _ *pm.ResourceScopeCriteria, entry pmdictionary.Entry) ([]resolver.Target, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.targets[entry.Definition.PerformanceMeasureDefinitionId], nil
}

func historyEntry(definitionID uuid.UUID) pmdictionary.Entry {
	return pmdictionary.Entry{
		Definition: common.MeasurementDefinition{PerformanceMeasureDefinitionId: definitionID},
	}
}

func historyTarget(typeID uuid.UUID) resolver.Target {
	return resolver.Target{Object: pm.MeasuredResource{ObjectTypeId: typeID}}
}

type historyKey struct {
	objectTypeID uuid.UUID
	definitionID uuid.UUID
}

func historyByPair(history []models.CollectedMeasurement) map[historyKey]models.CollectedMeasurement {
	out := make(map[historyKey]models.CollectedMeasurement, len(history))
	for _, m := range history {
		out[historyKey{objectTypeID: m.ObjectTypeId, definitionID: m.PerformanceMeasurementDefinitionId}] = m
	}
	return out
}

func expectTimes(g Gomega, actual *[]time.Time, expected ...time.Time) {
	g.Expect(actual).ToNot(BeNil())
	g.Expect(*actual).To(HaveLen(len(expected)))
	for i := range expected {
		g.Expect((*actual)[i]).To(BeTemporally("==", expected[i]))
	}
}

func testJobHistoryLifecycleStaleSnapshot(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}

	_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
	requireDatabaseSuccess(t, err)
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	jobID, definitionID, typeID := uuid.New(), uuid.New(), uuid.New()
	job, err := r.CreateJob(ctx, models.MeasurementJob{
		ID: jobID,
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           300,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"},
		},
	})
	requireDatabaseSuccess(t, err)
	staleActiveJob := *job

	catalog := &historyCatalog{entries: []pmdictionary.Entry{historyEntry(definitionID)}}
	scopeResolver := &historyResolver{targets: map[uuid.UUID][]resolver.Target{
		definitionID: {historyTarget(typeID)},
	}}
	added := time.Unix(1000, 0).UTC()
	stopped := added.Add(time.Hour)
	observed := stopped.Add(time.Hour)
	now := added
	reconciler := &jobhistory.Reconciler{
		Repository: r,
		Catalog:    catalog,
		Resolver:   scopeResolver,
		Now:        func() time.Time { return now },
	}
	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, *job))

	// Suspend the job after the caller captured its ACTIVE snapshot.
	_, err = pool.Exec(ctx, `UPDATE measurement_job
		SET state = 'SUSPENDED', status = 'IDLE', suspension = '{}', last_active_at = $2
		WHERE id = $1`, jobID, stopped)
	requireDatabaseSuccess(t, err)
	now = observed

	// The stale ACTIVE snapshot must not leave the history active.
	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, staleActiveJob))
	history, err := r.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(HaveLen(1))
	g.Expect(history[0].IsCurrentlyMeasured).To(BeFalse())
	expectTimes(g, history[0].TimeDeleted, stopped)

	// Simulate a stale writer that added a period after the stop time. The
	// next lifecycle pass must still close it.
	lateAddition := stopped.Add(time.Minute)
	requireDatabaseSuccess(t, r.SaveCollectedMeasurement(ctx, models.CollectedMeasurement{
		JobID: jobID,
		CollectedMeasurement: pm.CollectedMeasurement{
			ObjectTypeId:                       typeID,
			PerformanceMeasurementDefinitionId: definitionID,
			IsCurrentlyMeasured:                true,
			TimeAdded:                          &[]time.Time{lateAddition},
		},
	}))
	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, staleActiveJob))
	history, err = r.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(HaveLen(1))
	g.Expect(history[0].IsCurrentlyMeasured).To(BeFalse())
	g.Expect(history[0].TimeDeleted).ToNot(BeNil())
	g.Expect((*history[0].TimeDeleted)[len(*history[0].TimeDeleted)-1]).To(BeTemporally(">", lateAddition))
}

func testJobHistoryReconciliation(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	g := NewWithT(t)
	r := &repo.PerformanceRepository{Db: pool}

	_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
	requireDatabaseSuccess(t, err)
	defer func() {
		_, err := pool.Exec(ctx, "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	jobID := uuid.New()
	job, err := r.CreateJob(ctx, models.MeasurementJob{
		ID: jobID,
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           300,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"},
		},
	})
	requireDatabaseSuccess(t, err)

	firstDefinition, secondDefinition := uuid.New(), uuid.New()
	firstType, secondType := uuid.New(), uuid.New()
	catalog := &historyCatalog{entries: []pmdictionary.Entry{historyEntry(firstDefinition)}}
	scopeResolver := &historyResolver{targets: map[uuid.UUID][]resolver.Target{
		firstDefinition: {historyTarget(firstType), historyTarget(firstType)},
	}}
	added := time.Unix(1000, 0).UTC()
	removed := time.Unix(2000, 0).UTC()
	restored := time.Unix(3000, 0).UTC()
	now := added
	reconciler := &jobhistory.Reconciler{
		Repository: r,
		Catalog:    catalog,
		Resolver:   scopeResolver,
		Now:        func() time.Time { return now },
	}

	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, *job))
	history, err := r.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(HaveLen(1))
	g.Expect(history[0].PerformanceMeasurementDefinitionId).To(Equal(firstDefinition))
	g.Expect(history[0].ObjectTypeId).To(Equal(firstType))
	g.Expect(history[0].IsCurrentlyMeasured).To(BeTrue())
	expectTimes(g, history[0].TimeAdded, added)

	// Repeating the same reconciliation does not duplicate timestamps.
	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, *job))
	history, err = r.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(HaveLen(1))
	expectTimes(g, history[0].TimeAdded, added)

	// A changed catalog/resolver pair closes the old period and opens a new one.
	catalog.entries = []pmdictionary.Entry{historyEntry(secondDefinition)}
	scopeResolver.targets = map[uuid.UUID][]resolver.Target{
		secondDefinition: {historyTarget(secondType)},
	}
	now = removed
	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, *job))
	history, err = r.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	byPair := historyByPair(history)
	g.Expect(byPair).To(HaveLen(2))
	firstKey := historyKey{objectTypeID: firstType, definitionID: firstDefinition}
	secondKey := historyKey{objectTypeID: secondType, definitionID: secondDefinition}
	g.Expect(byPair[firstKey].IsCurrentlyMeasured).To(BeFalse())
	expectTimes(g, byPair[firstKey].TimeDeleted, removed)
	g.Expect(byPair[secondKey].IsCurrentlyMeasured).To(BeTrue())
	expectTimes(g, byPair[secondKey].TimeAdded, removed)

	// Restoring the original pair reopens its existing history row.
	catalog.entries = []pmdictionary.Entry{historyEntry(firstDefinition)}
	scopeResolver.targets = map[uuid.UUID][]resolver.Target{
		firstDefinition: {historyTarget(firstType)},
	}
	now = restored
	requireDatabaseSuccess(t, reconciler.ReconcileJob(ctx, *job))
	history, err = r.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	byPair = historyByPair(history)
	g.Expect(byPair[firstKey].IsCurrentlyMeasured).To(BeTrue())
	expectTimes(g, byPair[firstKey].TimeAdded, added, restored)
	expectTimes(g, byPair[firstKey].TimeDeleted, removed)

	// A fresh connection sees the committed history.
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	requireDatabaseSuccess(t, err)
	defer func() { requireDatabaseSuccess(t, conn.Close(ctx)) }()
	reader := &repo.PerformanceRepository{Db: conn}
	history, err = reader.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	g.Expect(history).To(HaveLen(2))

	// A discovery failure leaves history unchanged.
	scopeResolver.err = errors.New("inventory unavailable")
	err = reconciler.ReconcileJob(ctx, *job)
	g.Expect(err).To(HaveOccurred())
	afterFailure, err := reader.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	g.Expect(afterFailure).To(Equal(history))
	scopeResolver.err = nil

	// Concurrent triggers are serialized and do not duplicate timestamps.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- reconciler.ReconcileJob(ctx, *job)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		requireDatabaseSuccess(t, err)
	}
	history, err = reader.ListCollectedMeasurements(ctx, jobID)
	requireDatabaseSuccess(t, err)
	byPair = historyByPair(history)
	expectTimes(g, byPair[firstKey].TimeAdded, added, restored)
	expectTimes(g, byPair[secondKey].TimeAdded, removed)
}
