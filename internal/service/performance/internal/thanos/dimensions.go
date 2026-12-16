/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanos

import (
	"slices"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// MeasurementDimensions projects labels through the dictionary keep-list.
// Some recipes measure a workload pod or component job. Preserve these labels
// only when explicitly selected by the mapping. Never expose source plumbing.
func MeasurementDimensions(labels map[string]string, mapping pmdictionary.Mapping) map[string]string {
	dimensions := make(map[string]string)
	for _, key := range mapping.MeasurementDimensionLabels {
		if slices.Contains(mapping.ResourceIdentityLabels, key) {
			continue
		}
		switch key {
		case "__name__", "cluster", "clusterID", "tenant_id", "receive":
			continue
		}
		if value, found := labels[key]; found {
			dimensions[key] = value
		}
	}
	return dimensions
}
