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
