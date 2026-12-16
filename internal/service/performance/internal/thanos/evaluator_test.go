/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanos

import (
	"maps"
	"testing"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

func TestVerifiedSampleTime(t *testing.T) {
	first := time.Unix(100, 0)
	second := first.Add(time.Second)
	for _, tc := range []struct {
		inputs []time.Time
		skew   time.Duration
		valid  bool
	}{
		{[]time.Time{first}, 0, true},
		{[]time.Time{second, first}, time.Second, true},
		{[]time.Time{first, second}, time.Millisecond, false},
		{[]time.Time{first, {}}, time.Second, false},
		{nil, time.Second, false},
		{[]time.Time{first}, -1, false},
	} {
		got, ok := VerifiedSampleTime(tc.inputs, tc.skew)
		if ok != tc.valid || (ok && !got.Equal(first)) {
			t.Errorf("inputs %v, skew %v: got %v, %t", tc.inputs, tc.skew, got, ok)
		}
	}
}

func TestMeasurementDimensions(t *testing.T) {
	labels := map[string]string{"device": "vda", "pod": "exporter", "job": "etcd", "receive": "a", "tenant_id": "b", "cluster": "c", "instance": "node"}
	got := MeasurementDimensions(labels, pmdictionary.Mapping{MeasurementDimensionLabels: []string{"device", "job", "missing", "receive", "tenant_id", "cluster", "instance"}, ResourceIdentityLabels: []string{"instance"}})
	if !maps.Equal(got, map[string]string{"device": "vda", "job": "etcd"}) {
		t.Fatal(got)
	}
}
