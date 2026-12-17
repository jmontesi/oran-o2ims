/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models_test

import (
	"testing"

	"github.com/oapi-codegen/nullable"
	. "github.com/onsi/gomega"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

func TestConfigurationWireRoundTrip(t *testing.T) {
	g := NewWithT(t)
	config := models.PerformanceServiceConfiguration{RetentionPeriod: 7}
	g.Expect(config.ToAPI().Extensions).To(BeNil())
	patch := models.ConfigurationPatchFromAPI(pm.PerformanceServiceConfigurationPatch{
		Extensions:      nullable.NewNullableWithValue(models.Extensions{}),
		RetentionPeriod: new(int32(14)),
	})
	patch.ApplyTo(&config)
	g.Expect(config.ToAPI().Extensions).To(HaveValue(Equal(models.Extensions{})))
	g.Expect(config.ToAPI().RetentionPeriod).To(Equal(int32(14)))

	patch = models.ConfigurationPatchFromAPI(pm.PerformanceServiceConfigurationPatch{})
	patch.ApplyTo(&config)
	g.Expect(config.ToAPI().Extensions).To(HaveValue(Equal(models.Extensions{})))

	patch = models.ConfigurationPatchFromAPI(pm.PerformanceServiceConfigurationPatch{
		Extensions: nullable.NewNullNullable[models.Extensions](),
	})
	patch.ApplyTo(&config)
	g.Expect(config.ToAPI().Extensions).To(BeNil())
}

func TestPerformanceServiceConfigurationPatchApplyTo(t *testing.T) {
	for _, tc := range []struct {
		name  string
		patch models.PerformanceServiceConfigurationPatch
		want  models.PerformanceServiceConfiguration
	}{
		{
			name:  "changing retention preserves omitted extensions",
			patch: models.PerformanceServiceConfigurationPatch{RetentionPeriod: new(14)},
			want:  models.PerformanceServiceConfiguration{RetentionPeriod: 14, Extensions: models.Extensions{"region": "east"}},
		},
		{
			name:  "null clears extensions",
			patch: models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullNullable[map[string]any]()},
			want:  models.PerformanceServiceConfiguration{RetentionPeriod: 7},
		},
		{
			name: "object merges with existing extensions",
			patch: models.PerformanceServiceConfigurationPatch{
				Extensions: nullable.NewNullableWithValue(map[string]any{"site": "A"}),
			},
			want: models.PerformanceServiceConfiguration{
				RetentionPeriod: 7,
				Extensions:      models.Extensions{"region": "east", "site": "A"},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			config := models.PerformanceServiceConfiguration{RetentionPeriod: 7, Extensions: models.Extensions{"region": "east"}}
			tc.patch.ApplyTo(&config)
			g.Expect(config).To(Equal(tc.want))
		})
	}
}
