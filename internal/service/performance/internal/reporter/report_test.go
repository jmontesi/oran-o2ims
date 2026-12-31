/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

func boolPtr(v bool) *bool { return &v }

func intPtrReport(v int) *int { return &v }

func sampleValue(t *testing.T, value *json.RawMessage) float64 {
	t.Helper()
	if value == nil {
		t.Fatal("expected a measurement value")
	}
	var out float64
	if err := json.Unmarshal(*value, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func reportValue(t *testing.T, report pm.PerformanceMeasurementReport) pm.MeasurementValue {
	t.Helper()
	if len(report.JobReports) != 1 || len(report.JobReports[0].MeasuredResources) != 1 ||
		len(report.JobReports[0].MeasuredResources[0].MeasurementValues) != 1 {
		t.Fatalf("unexpected report shape: %+v", report)
	}
	return report.JobReports[0].MeasuredResources[0].MeasurementValues[0]
}

func TestSamplePolicy(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	jobID, definitionID, objectID := uuid.New(), uuid.New(), uuid.New()
	job := testJob(jobID, pm.ACTIVE)
	entry := testEntry(definitionID, "cpu")
	sub := testSubscription(uuid.New())
	sample := thanos.EvaluatedSample{
		Object:         pm.MeasuredResource{ObjectClass: pm.ObjectClass("oran.o2ims.cluster.ClusterResource"), ObjectId: objectID, ObjectTypeId: uuid.New()},
		DefinitionID:   definitionID,
		EvaluationTime: now,
		Value:          2,
	}
	key := NewSeriesKey(sub.ID, jobID, sample)
	cases := []struct {
		name     string
		mode     pm.PerformanceReportingFrequencySubscriptionMode
		suppress bool
		previous SeriesState
		mutate   func(*thanos.EvaluatedSample)
		wantEmit bool
	}{
		{
			name:     "first seen SAMPLE emits",
			mode:     pm.SAMPLE,
			wantEmit: true,
		},
		{
			name:     "SAMPLE without suppression emits every new evaluation",
			mode:     pm.SAMPLE,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 2, LastSample: sample},
			wantEmit: true,
		},
		{
			name:     "SAMPLE suppresses unchanged value",
			mode:     pm.SAMPLE,
			suppress: true,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 2, LastSample: sample},
		},
		{
			name:     "SAMPLE emits changed suspect flag",
			mode:     pm.SAMPLE,
			suppress: true,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 2, LastSample: sample},
			mutate: func(s *thanos.EvaluatedSample) {
				s.IsSuspect = true
			},
			wantEmit: true,
		},
		{
			name:     "SAMPLE emits recovery from unavailable",
			mode:     pm.SAMPLE,
			suppress: true,
			previous: SeriesState{
				LastEvaluationTime:    now.Add(-time.Minute),
				LastValue:             2,
				LastSample:            sample,
				LastUnavailableStatus: string(pm.DATAUNAVAILABLE),
			},
			wantEmit: true,
		},
		{
			name:     "ON_CHANGE suppresses unchanged value",
			mode:     pm.ONCHANGE,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 2, LastSample: sample},
		},
		{
			name:     "ON_CHANGE emits changed value",
			mode:     pm.ONCHANGE,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 1, LastSample: sample},
			wantEmit: true,
		},
		{
			name:     "TARGET_DEFINED follows ON_CHANGE when suppressing",
			mode:     pm.TARGETDEFINED,
			suppress: true,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 2, LastSample: sample},
		},
		{
			name:     "TARGET_DEFINED follows SAMPLE without suppression",
			mode:     pm.TARGETDEFINED,
			previous: SeriesState{LastEvaluationTime: now.Add(-time.Minute), LastValue: 2, LastSample: sample},
			wantEmit: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sub.Definition.MeasurementReportingFrequency.SubscriptionMode = tc.mode
			sub.Definition.MeasurementReportingFrequency.SuppressRedundant = &tc.suppress
			candidate := sample
			if tc.mutate != nil {
				tc.mutate(&candidate)
			}
			state := map[SeriesKey]SeriesState{}
			if tc.previous.LastEvaluationTime != (time.Time{}) {
				state[key] = tc.previous
			}
			report, next, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
				sub,
				[]models.MeasurementJob{job},
				map[uuid.UUID]pmdictionary.Entry{definitionID: entry},
				map[uuid.UUID]thanos.Result{jobID: {Samples: []thanos.EvaluatedSample{candidate}}},
				state,
				now,
			)
			if err != nil {
				t.Fatal(err)
			}
			if hasReport != tc.wantEmit {
				t.Fatalf("hasReport = %v, want %v", hasReport, tc.wantEmit)
			}
			if tc.wantEmit {
				value := reportValue(t, report)
				if sampleValue(t, value.Value) != candidate.Value {
					t.Fatalf("value = %v, want %v", sampleValue(t, value.Value), candidate.Value)
				}
				if next[key].LastReportedSample.Value != candidate.Value {
					t.Fatalf("last reported = %v, want %v", next[key].LastReportedSample.Value, candidate.Value)
				}
			} else if next[key].LastEvaluationTime != now {
				t.Fatalf("last evaluation time = %s, want %s", next[key].LastEvaluationTime, now)
			}
		})
	}
}

func TestHeartbeatUsesLastReportedSample(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	jobID, definitionID, objectID := uuid.New(), uuid.New(), uuid.New()
	job := testJob(jobID, pm.ACTIVE)
	entry := testEntry(definitionID, "cpu")
	sub := testSubscription(uuid.New())
	sub.Definition.MeasurementReportingFrequency.SubscriptionMode = pm.SAMPLE
	sub.Definition.MeasurementReportingFrequency.SuppressRedundant = boolPtr(true)
	sub.Definition.MeasurementReportingFrequency.HeartbeatInterval = intPtrReport(60)
	reportedTime := now.Add(-3 * time.Minute)
	lastReported := thanos.EvaluatedSample{
		Object:         pm.MeasuredResource{ObjectClass: pm.ObjectClass("oran.o2ims.cluster.ClusterResource"), ObjectId: objectID, ObjectTypeId: uuid.New()},
		DefinitionID:   definitionID,
		EvaluationTime: reportedTime,
		Value:          1,
	}
	current := lastReported
	current.EvaluationTime = now.Add(-time.Minute)
	current.Value = 2
	key := NewSeriesKey(sub.ID, jobID, current)
	state := map[SeriesKey]SeriesState{
		key: {
			LastEvaluationTime: now.Add(-2 * time.Minute),
			LastReportedAt:     now.Add(-2 * time.Minute),
			LastValue:          2,
			LastSample:         current,
			LastReportedSample: lastReported,
		},
	}

	report, next, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
		sub,
		[]models.MeasurementJob{job},
		map[uuid.UUID]pmdictionary.Entry{definitionID: entry},
		map[uuid.UUID]thanos.Result{jobID: {Samples: []thanos.EvaluatedSample{current}}},
		state,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !hasReport {
		t.Fatal("expected heartbeat report")
	}
	value := reportValue(t, report)
	if sampleValue(t, value.Value) != 1 {
		t.Fatalf("heartbeat value = %v, want 1", sampleValue(t, value.Value))
	}
	if value.MeasurementCollectionTime == nil || !value.MeasurementCollectionTime.Equal(reportedTime) {
		t.Fatalf("heartbeat time = %v, want %s", value.MeasurementCollectionTime, reportedTime)
	}
	if next[key].LastReportedAt != now {
		t.Fatalf("last reported at = %s, want %s", next[key].LastReportedAt, now)
	}
	if next[key].LastSample.Value != 2 {
		t.Fatalf("last evaluated sample = %v, want 2", next[key].LastSample.Value)
	}
}

func TestBuildReportGroupsAndSorts(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	jobA := testJob(uuid.MustParse("00000000-0000-0000-0000-000000000001"), pm.ACTIVE)
	jobB := testJob(uuid.MustParse("00000000-0000-0000-0000-000000000002"), pm.ACTIVE)
	defA := uuid.MustParse("00000000-0000-0000-0000-000000000011")
	defB := uuid.MustParse("00000000-0000-0000-0000-000000000012")
	objA := uuid.MustParse("00000000-0000-0000-0000-000000000021")
	objB := uuid.MustParse("00000000-0000-0000-0000-000000000022")
	entryA := testEntry(defA, "a")
	entryB := testEntry(defB, "b")
	jobA.Definition.ConsumerPerformanceJobId = stringPtr("job-a")
	jobB.Definition.ConsumerPerformanceJobId = stringPtr("job-b")
	sub := testSubscription(uuid.New())
	sub.Definition.ConsumerPerformanceSubscriptionId = stringPtr("sub-consumer")
	samples := map[uuid.UUID]thanos.Result{
		jobB.ID: {Samples: []thanos.EvaluatedSample{
			{Object: pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: objB, ObjectTypeId: uuid.New()}, DefinitionID: defB, EvaluationTime: now, Value: 4, Dimensions: map[string]string{"device": "sdb"}},
			{Object: pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: objA, ObjectTypeId: uuid.New()}, DefinitionID: defA, EvaluationTime: now, Value: 3},
		}},
		jobA.ID: {Samples: []thanos.EvaluatedSample{
			{Object: pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: objA, ObjectTypeId: uuid.New()}, DefinitionID: defB, EvaluationTime: now, Value: 2},
		}},
	}
	report, _, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
		sub,
		[]models.MeasurementJob{jobB, jobA},
		map[uuid.UUID]pmdictionary.Entry{defA: entryA, defB: entryB},
		samples,
		nil,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !hasReport {
		t.Fatal("expected report")
	}
	if report.ConsumerPerformanceSubscriptionId == nil || *report.ConsumerPerformanceSubscriptionId != "sub-consumer" {
		t.Fatalf("consumer subscription = %v", report.ConsumerPerformanceSubscriptionId)
	}
	if len(report.JobReports) != 2 || report.JobReports[0].PerformanceJobId != jobA.ID || report.JobReports[1].PerformanceJobId != jobB.ID {
		t.Fatalf("job order = %+v", report.JobReports)
	}
	if report.JobReports[0].ConsumerJobId == nil || *report.JobReports[0].ConsumerJobId != "job-a" {
		t.Fatalf("consumer job = %v", report.JobReports[0].ConsumerJobId)
	}
	firstResource := report.JobReports[0].MeasuredResources[0]
	if firstResource.ObjectId != objA || len(firstResource.MeasurementValues) != 1 {
		t.Fatalf("resource = %+v", firstResource)
	}
	if firstResource.MeasurementValues[0].PerformanceMeasurementId == nil || *firstResource.MeasurementValues[0].PerformanceMeasurementId != 7 {
		t.Fatalf("measurement ID = %v", firstResource.MeasurementValues[0].PerformanceMeasurementId)
	}
	secondJobValues := report.JobReports[1].MeasuredResources
	if len(secondJobValues) != 2 || secondJobValues[0].ObjectId != objA || secondJobValues[1].ObjectId != objB {
		t.Fatalf("resource order = %+v", secondJobValues)
	}
	if secondJobValues[1].MeasurementValues[0].Extensions == nil ||
		secondJobValues[1].MeasurementValues[0].Extensions.MeasurementDimensions == nil ||
		(*secondJobValues[1].MeasurementValues[0].Extensions.MeasurementDimensions)["device"] != "sdb" {
		t.Fatalf("dimensions = %+v", secondJobValues[1].MeasurementValues[0].Extensions)
	}
}

func TestBuildReportMissingCoverage(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	job := testJob(uuid.New(), pm.ACTIVE)
	definitionID := uuid.New()
	entry := testEntry(definitionID, "cpu")
	objectID := uuid.New()
	missingTime := now.Add(-time.Minute)
	results := map[uuid.UUID]thanos.Result{
		job.ID: {Unavailable: []thanos.Missing{
			{
				Object:         pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: objectID, ObjectTypeId: uuid.New()},
				DefinitionID:   &definitionID,
				EvaluationTime: &missingTime,
				Dimensions:     map[string]string{"device": "sda"},
				Reason:         "NO_SERIES_RESOLVED",
			},
			{
				Object: pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: uuid.New(), ObjectTypeId: uuid.New()},
				Reason: "DATA_UNAVAILABLE",
			},
		}},
	}
	report, _, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
		testSubscription(uuid.New()),
		[]models.MeasurementJob{job},
		map[uuid.UUID]pmdictionary.Entry{definitionID: entry},
		results,
		nil,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !hasReport {
		t.Fatal("expected report")
	}
	if len(report.JobReports) != 1 || len(report.JobReports[0].MeasuredResources) != 2 {
		t.Fatalf("report = %+v", report)
	}
	var measureValue, resourceValue *pm.MeasurementValue
	for i := range report.JobReports[0].MeasuredResources {
		resource := &report.JobReports[0].MeasuredResources[i]
		for j := range resource.MeasurementValues {
			value := &resource.MeasurementValues[j]
			if value.Extensions != nil && value.Extensions.UnavailableScope != nil {
				switch *value.Extensions.UnavailableScope {
				case pm.MeasurementValueExtensionsUnavailableScopeMEASURE:
					measureValue = value
				case pm.MeasurementValueExtensionsUnavailableScopeRESOURCE:
					resourceValue = value
				}
			}
		}
	}
	if measureValue == nil || resourceValue == nil {
		t.Fatalf("missing values = %+v", report.JobReports[0].MeasuredResources)
	}
	if measureValue.Extensions.DataStatus == nil || *measureValue.Extensions.DataStatus != pm.DATAUNAVAILABLE {
		t.Fatalf("data status = %v", measureValue.Extensions.DataStatus)
	}
	if measureValue.Extensions.MeasurementTypeId == nil || *measureValue.Extensions.MeasurementTypeId != definitionID {
		t.Fatalf("measurement type = %v", measureValue.Extensions.MeasurementTypeId)
	}
	if measureValue.MeasurementCollectionTime == nil || !measureValue.MeasurementCollectionTime.Equal(missingTime) {
		t.Fatalf("collection time = %v", measureValue.MeasurementCollectionTime)
	}
	if resourceValue.MeasurementCollectionTime == nil || !resourceValue.MeasurementCollectionTime.Equal(now) {
		t.Fatalf("resource collection time = %v", resourceValue.MeasurementCollectionTime)
	}
}

func TestBuildReportEmptyMatch(t *testing.T) {
	state := map[SeriesKey]SeriesState{}
	report, next, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
		testSubscription(uuid.New()), nil, nil, nil, state, time.Unix(1000, 0),
	)
	if err != nil {
		t.Fatal(err)
	}
	if hasReport {
		t.Fatalf("unexpected report: %+v", report)
	}
	if len(next) != 0 {
		t.Fatalf("state changed: %+v", next)
	}
}

func TestBuildReportAllSuppressedCommitsState(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	jobID, definitionID, objectID := uuid.New(), uuid.New(), uuid.New()
	job := testJob(jobID, pm.ACTIVE)
	entry := testEntry(definitionID, "cpu")
	sub := testSubscription(uuid.New())
	sub.Definition.MeasurementReportingFrequency.SubscriptionMode = pm.SAMPLE
	sub.Definition.MeasurementReportingFrequency.SuppressRedundant = boolPtr(true)
	sample := thanos.EvaluatedSample{
		Object:         pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: objectID, ObjectTypeId: uuid.New()},
		DefinitionID:   definitionID,
		EvaluationTime: now,
		Value:          2,
	}
	key := NewSeriesKey(sub.ID, jobID, sample)
	state := map[SeriesKey]SeriesState{
		key: {
			LastEvaluationTime: now.Add(-time.Minute),
			LastValue:          2,
			LastSample:         sample,
		},
	}
	_, next, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
		sub,
		[]models.MeasurementJob{job},
		map[uuid.UUID]pmdictionary.Entry{definitionID: entry},
		map[uuid.UUID]thanos.Result{jobID: {Samples: []thanos.EvaluatedSample{sample}}},
		state,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if hasReport {
		t.Fatal("unexpected report")
	}
	if next[key].LastEvaluationTime != now || next[key].LastSample.Value != 2 {
		t.Fatalf("state was not advanced: %+v", next[key])
	}
}

func stringPtr(v string) *string { return &v }

func countValues(report pm.PerformanceMeasurementReport) int {
	count := 0
	for _, job := range report.JobReports {
		for _, resource := range job.MeasuredResources {
			count += len(resource.MeasurementValues)
		}
	}
	return count
}

func TestSecondsDurationSaturates(t *testing.T) {
	// maxSeconds is the largest whole-second value that fits in a Duration;
	// larger values saturate at the true maximum duration.
	maxSeconds := int64(1<<63-1) / int64(time.Second)
	cases := []struct {
		seconds int
		want    time.Duration
	}{
		{seconds: 0, want: 0},
		{seconds: -1, want: 0},
		{seconds: 1, want: time.Second},
		{seconds: int(maxSeconds), want: time.Duration(maxSeconds) * time.Second},
		{seconds: int(maxSeconds + 1), want: time.Duration(1<<63 - 1)},
	}
	for _, tc := range cases {
		if got := secondsDuration(tc.seconds); got != tc.want {
			t.Fatalf("secondsDuration(%d) = %s, want %s", tc.seconds, got, tc.want)
		}
	}
}

func TestBuildReportMixedSampleAndMissingDoesNotRewindState(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	missingTime := now.Add(-5 * time.Minute)
	sampleTime := now
	job := testJob(uuid.New(), pm.ACTIVE)
	definitionID := uuid.New()
	entry := testEntry(definitionID, "cpu")
	objectID := uuid.New()
	object := pm.MeasuredResource{
		ObjectClass:  pm.ObjectClass("class"),
		ObjectId:     objectID,
		ObjectTypeId: uuid.New(),
	}
	sub := testSubscription(uuid.New())
	results := map[uuid.UUID]thanos.Result{
		job.ID: {
			Samples: []thanos.EvaluatedSample{{
				Object: object, DefinitionID: definitionID, EvaluationTime: sampleTime, Value: 2,
			}},
			Unavailable: []thanos.Missing{{
				Object: object, DefinitionID: &definitionID, EvaluationTime: &missingTime, Reason: "NO_SERIES_RESOLVED",
			}},
		},
	}
	engine := newSchedulerTestEngine(t, &fakeRepository{})
	first, state, hasReport, err := engine.buildReport(
		sub, []models.MeasurementJob{job}, map[uuid.UUID]pmdictionary.Entry{definitionID: entry}, results, nil, now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !hasReport || countValues(first) != 2 {
		t.Fatalf("first report values = %d, want 2", countValues(first))
	}
	key := NewSeriesKey(sub.ID, job.ID, thanos.EvaluatedSample{
		Object: object, DefinitionID: definitionID, EvaluationTime: sampleTime, Value: 2,
	})
	if !state[key].LastEvaluationTime.Equal(sampleTime) {
		t.Fatalf("watermark = %s, want %s", state[key].LastEvaluationTime, sampleTime)
	}
	if state[key].LastSample.Value != 2 || state[key].LastUnavailableStatus != "" {
		t.Fatalf("state = %+v, want the newer sample", state[key])
	}

	_, state, hasReport, err = engine.buildReport(
		sub, []models.MeasurementJob{job}, map[uuid.UUID]pmdictionary.Entry{definitionID: entry}, results, state, now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if hasReport {
		t.Fatal("repeated tick emitted a duplicate report")
	}
	if !state[key].LastEvaluationTime.Equal(sampleTime) {
		t.Fatalf("watermark moved backwards to %s", state[key].LastEvaluationTime)
	}
}

func TestHeartbeatLargeIntervalDoesNotFire(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	jobID, definitionID, objectID := uuid.New(), uuid.New(), uuid.New()
	job := testJob(jobID, pm.ACTIVE)
	entry := testEntry(definitionID, "cpu")
	sub := testSubscription(uuid.New())
	sub.Definition.MeasurementReportingFrequency.SubscriptionMode = pm.SAMPLE
	sub.Definition.MeasurementReportingFrequency.SuppressRedundant = boolPtr(true)
	sub.Definition.MeasurementReportingFrequency.HeartbeatInterval = intPtrReport(int(int64(1<<63-1)/int64(time.Second)) + 1)
	sample := thanos.EvaluatedSample{
		Object:         pm.MeasuredResource{ObjectClass: pm.ObjectClass("class"), ObjectId: objectID, ObjectTypeId: uuid.New()},
		DefinitionID:   definitionID,
		EvaluationTime: now.Add(-time.Minute),
		Value:          1,
	}
	key := NewSeriesKey(sub.ID, jobID, sample)
	state := map[SeriesKey]SeriesState{
		key: {
			LastEvaluationTime: now.Add(-2 * time.Minute),
			LastReportedAt:     now.Add(-2 * time.Minute),
			LastValue:          1,
			LastSample:         sample,
			LastReportedSample: sample,
		},
	}
	_, next, hasReport, err := newSchedulerTestEngine(t, &fakeRepository{}).buildReport(
		sub,
		[]models.MeasurementJob{job},
		map[uuid.UUID]pmdictionary.Entry{definitionID: entry},
		map[uuid.UUID]thanos.Result{jobID: {Samples: []thanos.EvaluatedSample{sample}}},
		state,
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	if hasReport {
		t.Fatal("overflowed heartbeat interval fired early")
	}
	if next[key].LastEvaluationTime != now.Add(-time.Minute) {
		t.Fatalf("state did not advance: %+v", next[key])
	}
}
