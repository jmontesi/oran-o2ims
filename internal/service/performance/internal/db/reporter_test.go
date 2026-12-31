/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	. "github.com/onsi/gomega"

	commonapi "github.com/openshift-kni/oran-o2ims/api/common"
	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/listener"
	notifierprovider "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/notifier_provider"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

type reporterCatalog struct {
	entry pmdictionary.Entry
}

func (f *reporterCatalog) ListDictionaries(context.Context) ([]common.PerformanceDictionary, error) {
	return nil, nil
}
func (f *reporterCatalog) GetDictionary(context.Context, uuid.UUID) (common.PerformanceDictionary, error) {
	return common.PerformanceDictionary{}, nil
}
func (f *reporterCatalog) GetDictionaryForType(context.Context, common.ObjectClass, uuid.UUID) (common.PerformanceDictionary, error) {
	return common.PerformanceDictionary{}, nil
}
func (f *reporterCatalog) ListDefinitions(context.Context, uuid.UUID) ([]common.MeasurementDefinition, error) {
	return nil, nil
}
func (f *reporterCatalog) Lookup(context.Context, uuid.UUID) (pmdictionary.Entry, error) {
	return f.entry, nil
}
func (f *reporterCatalog) Select(context.Context, pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	return []pmdictionary.Entry{f.entry}, nil
}
func (f *reporterCatalog) CheckAvailability(
	_ context.Context, _ pmdictionary.Entry, collectingCluster string, _, _ time.Time,
) (pmdictionary.Availability, error) {
	return pmdictionary.Availability{
		Advertised: true,
		Bindings:   []pmdictionary.SourceBinding{{CollectingCluster: collectingCluster}},
	}, nil
}
func (f *reporterCatalog) TierZeroJobs(context.Context) ([]models.MeasurementJob, error) {
	return nil, nil
}

type reporterResolver struct {
	target resolver.Target
}

func (f *reporterResolver) Resolve(
	context.Context, *pm.ResourceScopeCriteria, pmdictionary.Entry,
) ([]resolver.Target, error) {
	return []resolver.Target{f.target}, nil
}

type reporterEvaluator struct {
	target       resolver.Target
	definitionID uuid.UUID
	now          time.Time
}

func (f *reporterEvaluator) Evaluate(
	context.Context, []thanos.Query, thanos.Window,
) (thanos.Result, error) {
	return thanos.Result{
		Samples: []thanos.EvaluatedSample{{
			Object:         f.target.Object,
			DefinitionID:   f.definitionID,
			EvaluationTime: f.now,
			Value:          42,
		}},
		Health: thanos.Running,
	}, nil
}

type testClientProvider struct {
	client *http.Client
}

func (p testClientProvider) NewClient(context.Context, commonapi.AuthType) (*http.Client, error) {
	return p.client, nil
}

type recordingSink struct {
	notifications []*notifier.Notification
}

func (s *recordingSink) Notify(_ context.Context, notification *notifier.Notification) {
	s.notifications = append(s.notifications, notification)
}

func testReporterDelivery(t *testing.T, pool *pgxpool.Pool) {
	g := NewWithT(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	repository := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(context.Background(), "DELETE FROM performance_subscription")
		requireDatabaseSuccess(t, err)
		_, err = pool.Exec(context.Background(), "DELETE FROM measurement_job")
		requireDatabaseSuccess(t, err)
	}()

	callbackBodies := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read callback body: %v", err)
		}
		callbackBodies <- body
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	job := models.MeasurementJob{
		ID: uuid.New(),
		Definition: pm.MeasurementJobRequest{
			CollectionInterval:           60,
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"},
		},
	}
	_, err := repository.CreateJob(ctx, job)
	requireDatabaseSuccess(t, err)

	interval := 60
	sub := models.PerformanceSubscription{
		ID: uuid.New(),
		Definition: pm.PerformanceSubscriptionData{
			Callback:                server.URL,
			ReportDeliveryMechanism: pm.NOTIFICATION,
			MeasurementReportingFrequency: pm.PerformanceReportingFrequency{
				SubscriptionMode: pm.SAMPLE,
				ReportInterval:   &interval,
			},
			SubscriptionCriteria: pm.PerformanceSubscriptionCriteria{
				JobCriteria: &[]uuid.UUID{job.ID},
			},
		},
	}
	createdSub, err := repository.CreateSubscription(ctx, sub)
	requireDatabaseSuccess(t, err)

	definitionID := uuid.New()
	entry := pmdictionary.Entry{Definition: common.MeasurementDefinition{
		PerformanceMeasureDefinitionId: definitionID,
		PerformanceMeasureId:           7,
		MeasurementName:                "cpu",
	}}
	target := resolver.Target{
		Object: pm.MeasuredResource{
			ObjectClass:  pm.ObjectClass("oran.o2ims.cluster.ClusterResource"),
			ObjectId:     uuid.New(),
			ObjectTypeId: uuid.New(),
		},
		CollectingCluster: "hub",
	}
	now := time.Now().UTC().Truncate(time.Second)
	engine, err := reporter.New(reporter.Config{
		Repository:         repository,
		Catalog:            &reporterCatalog{entry: entry},
		Resolver:           &reporterResolver{target: target},
		Evaluator:          &reporterEvaluator{target: target, definitionID: definitionID, now: now},
		Delivery:           notifierprovider.OutboxDelivery{Outbox: repository},
		CollectionInterval: func(context.Context) (time.Duration, error) { return 5 * time.Minute, nil },
		GlobalCloudID:      uuid.New(),
		Now:                func() time.Time { return now },
	})
	requireDatabaseSuccess(t, err)
	requireDatabaseSuccess(t, engine.SyncSubscription(ctx, *createdSub))

	engineCtx, engineCancel := context.WithCancel(ctx)
	engineDone := make(chan error, 1)
	go func() { engineDone <- engine.Start(engineCtx) }()

	g.Eventually(func() int {
		entries, err := repository.PendingReports(ctx)
		if err != nil {
			return -1
		}
		return len(entries)
	}, 5*time.Second, 10*time.Millisecond).Should(Equal(1))
	entries, err := repository.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	report := entries[0].Report
	g.Expect(report.PerformanceSubscriptionId).To(Equal(sub.ID))
	g.Expect(report.JobReports).To(HaveLen(1))
	g.Expect(report.JobReports[0].PerformanceJobId).To(Equal(job.ID))
	g.Expect(report.JobReports[0].MeasuredResources).To(HaveLen(1))
	values := report.JobReports[0].MeasuredResources[0].MeasurementValues
	g.Expect(values).To(HaveLen(1))
	g.Expect(values[0].PerformanceMeasureName).ToNot(BeNil())
	g.Expect(*values[0].PerformanceMeasureName).To(Equal("cpu"))
	g.Expect(values[0].PerformanceMeasurementId).ToNot(BeNil())
	g.Expect(*values[0].PerformanceMeasurementId).To(Equal(int64(7)))
	g.Expect(values[0].Value).ToNot(BeNil())
	g.Expect(string(*values[0].Value)).To(Equal("42"))

	engineCancel()
	g.Eventually(engineDone, 5*time.Second).Should(Receive(BeNil()))

	claimerID := uuid.New()
	notificationProvider := notifierprovider.NewNotificationProvider(repository, claimerID)
	subscriptionProvider := &notifierprovider.SubscriptionProvider{Repository: repository}
	notifierEngine := notifier.NewNotifier(
		subscriptionProvider,
		notificationProvider,
		testClientProvider{client: server.Client()},
	)

	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		if err := notifierEngine.Run(ctx); err != nil {
			t.Errorf("notifier: %v", err)
		}
	}()
	go func() {
		defer workers.Done()
		listener.ListenForPerformancePgChannels(ctx, pool, repository, notifierEngine, claimerID)
	}()

	var body []byte
	g.Eventually(callbackBodies, 5*time.Second).Should(Receive(&body))
	g.Expect(string(body)).To(ContainSubstring(sub.ID.String()))
	g.Expect(string(body)).To(ContainSubstring(`"value":42`))
	g.Eventually(func() int {
		entries, err := repository.PendingReports(ctx)
		if err != nil {
			return -1
		}
		return len(entries)
	}, 5*time.Second, 10*time.Millisecond).Should(Equal(0))
	g.Eventually(func() int {
		stored, err := repository.GetSubscription(ctx, sub.ID)
		if err != nil {
			return 0
		}
		return stored.EventCursor
	}, 5*time.Second, 10*time.Millisecond).Should(BeNumerically(">", 0))

	cancel()
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()
	g.Eventually(done, 5*time.Second).Should(BeClosed())
}

func testReporterRecovery(t *testing.T, pool *pgxpool.Pool) {
	g := NewWithT(t)
	ctx := t.Context()
	repository := &repo.PerformanceRepository{Db: pool}
	defer func() {
		_, err := pool.Exec(context.Background(), "DELETE FROM performance_subscription")
		requireDatabaseSuccess(t, err)
	}()

	interval := 60
	sub := models.PerformanceSubscription{
		ID: uuid.New(),
		Definition: pm.PerformanceSubscriptionData{
			Callback:                "https://smo.example/callback",
			ReportDeliveryMechanism: pm.NOTIFICATION,
			MeasurementReportingFrequency: pm.PerformanceReportingFrequency{
				SubscriptionMode: pm.SAMPLE,
				ReportInterval:   &interval,
			},
			SubscriptionCriteria: pm.PerformanceSubscriptionCriteria{
				JobCriteria: &[]uuid.UUID{uuid.New()},
			},
		},
	}
	_, err := repository.CreateSubscription(ctx, sub)
	requireDatabaseSuccess(t, err)
	report := pm.PerformanceMeasurementReport{
		PerformanceSubscriptionId: sub.ID,
		GlobalCloudId:             uuid.New(),
		NotificationTime:          time.Now().UTC(),
		JobReports:                []pm.JobReport{},
	}
	requireDatabaseSuccess(t, repository.EnqueueReport(ctx, report))

	claimerID := uuid.New()
	firstSink := &recordingSink{}
	requireDatabaseSuccess(t, listener.NewListener(repository, firstSink, claimerID).Recover(ctx))
	g.Expect(firstSink.notifications).To(HaveLen(1))
	notificationID := firstSink.notifications[0].NotificationID
	entries, err := repository.PendingReports(ctx)
	requireDatabaseSuccess(t, err)
	g.Expect(entries).To(HaveLen(1))

	requireDatabaseSuccess(t, repository.ReleaseReportClaim(ctx, claimerID, notificationID))
	secondSink := &recordingSink{}
	requireDatabaseSuccess(t, listener.NewListener(repository, secondSink, claimerID).Recover(ctx))
	g.Expect(secondSink.notifications).To(HaveLen(1))
	g.Expect(secondSink.notifications[0].NotificationID).To(Equal(notificationID))
}
