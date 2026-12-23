/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models_test

import (
	"testing"

	. "github.com/onsi/gomega"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

func TestMeasurementJobDatabaseMapping(t *testing.T) {
	g := NewWithT(t)
	job := models.MeasurementJob{}

	g.Expect(job.TableName()).To(Equal("measurement_job"))
	g.Expect(job.PrimaryKey()).To(Equal("id"))
	g.Expect(job.OnConflict()).To(BeEmpty())
	g.Expect(svcutils.GetAllDBTagsFromStruct(job)).To(Equal(svcutils.DBTag{
		"ID": "id", "Version": "version", "Definition": "definition", "State": "state",
		"Status": "status", "Preinstalled": "preinstalled", "Suspension": "suspension",
		"LastActiveAt": "last_active_at",
	}))
}
