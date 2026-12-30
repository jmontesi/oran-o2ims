/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

func TestPerSeriesWatermark(t *testing.T) {
	sub, job := uuid.New(), uuid.New()
	sample := thanos.EvaluatedSample{DefinitionID: uuid.New(), EvaluationTime: time.Unix(100, 0), Dimensions: map[string]string{"device": "a&b", "mountpoint": "/"}}
	first := NewSeriesKey(sub, job, sample)
	sample.Dimensions = map[string]string{"mountpoint": "/", "device": "a&b"}
	if NewSeriesKey(sub, job, sample) != first {
		t.Fatal("unstable dimension key")
	}
	state := map[SeriesKey]SeriesState{first: {LastEvaluationTime: sample.EvaluationTime}}
	if state[first].IsNewEvaluation(sample.EvaluationTime) || state[first].IsNewEvaluation(sample.EvaluationTime.Add(-time.Second)) {
		t.Fatal("re-emitted an old sample")
	}
	sample.Dimensions["device"] = "b"
	if !state[NewSeriesKey(sub, job, sample)].IsNewEvaluation(sample.EvaluationTime) {
		t.Fatal("dropped another disk's sample")
	}
	if !state[first].IsNewEvaluation(sample.EvaluationTime.Add(time.Second)) {
		t.Fatal("dropped a fresh sample")
	}
}

func TestSeriesStateTracksEvaluatedAndReportedSamples(t *testing.T) {
	now := time.Unix(100, 0)
	state := SeriesState{
		LastEvaluationTime: now,
		LastSample:         thanos.EvaluatedSample{Value: 2},
		LastReportedSample: thanos.EvaluatedSample{Value: 1},
	}
	if state.LastSample.Value == state.LastReportedSample.Value {
		t.Fatal("evaluated and reported samples were conflated")
	}
	if state.IsNewEvaluation(now) || state.IsNewEvaluation(now.Add(-time.Second)) {
		t.Fatal("equal or older evaluation was considered new")
	}
	if !state.IsNewEvaluation(now.Add(time.Second)) {
		t.Fatal("newer evaluation was rejected")
	}
}
