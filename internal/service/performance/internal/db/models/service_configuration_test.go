/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models_test

import (
	"encoding/json"
	"testing"

	"github.com/oapi-codegen/nullable"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

func TestExtensionsUnmarshalJSON(t *testing.T) {
	g := NewWithT(t)
	var extensions models.Extensions
	err := json.Unmarshal([]byte(`{"id":9007199254740993}`), &extensions)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(extensions["id"]).To(Equal(json.Number("9007199254740993")))

	err = json.Unmarshal([]byte(`[]`), &extensions)
	g.Expect(err).To(HaveOccurred())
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
