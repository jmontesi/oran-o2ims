/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanos

import (
	"maps"
	"testing"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

func TestMeasurementDimensions(t *testing.T) {
	labels := map[string]string{"device": "vda", "pod": "exporter", "job": "etcd", "receive": "a", "tenant_id": "b", "cluster": "c", "instance": "node"}
	got := MeasurementDimensions(labels, pmdictionary.Mapping{MeasurementDimensionLabels: []string{"device", "job", "missing", "receive", "tenant_id", "cluster", "instance"}, ResourceIdentityLabels: []string{"instance"}})
	if !maps.Equal(got, map[string]string{"device": "vda", "job": "etcd"}) {
		t.Fatal(got)
	}
}
