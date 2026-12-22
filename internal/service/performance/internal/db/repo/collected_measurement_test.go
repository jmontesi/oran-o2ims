/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/gomega"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func TestSaveCollectedMeasurement(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	job, object, definition := uuid.New(), uuid.New(), uuid.New()
	at := time.Unix(100, 0)
	m := models.CollectedMeasurement{JobID: job, CollectedMeasurement: pm.CollectedMeasurement{
		ObjectTypeId: object, PerformanceMeasurementDefinitionId: definition,
		IsCurrentlyMeasured: true, TimeAdded: &[]time.Time{at},
	}}

	pool.ExpectExec("INSERT INTO collected_measurement").WithArgs(job, object, definition, *m.TimeAdded, true).
		WillReturnResult(pgconn.NewCommandTag("INSERT 0 1"))
	g.Expect(r.SaveCollectedMeasurement(t.Context(), m)).ToNot(HaveOccurred())

	m.IsCurrentlyMeasured = false
	m.TimeAdded = nil
	removed := at.Add(time.Minute)
	m.TimeDeleted = &[]time.Time{removed}
	pool.ExpectExec("UPDATE collected_measurement").WithArgs(removed, false, job, object, definition, removed).
		WillReturnResult(pgconn.NewCommandTag("UPDATE 0"))
	g.Expect(r.SaveCollectedMeasurement(t.Context(), m)).ToNot(HaveOccurred())

	dbErr := errors.New("write failed")
	pool.ExpectExec("UPDATE collected_measurement").WithArgs(removed, false, job, object, definition, removed).
		WillReturnError(dbErr)
	g.Expect(r.SaveCollectedMeasurement(t.Context(), m)).To(MatchError(dbErr))
}

func TestSaveCollectedMeasurementRejectsInvalidChange(t *testing.T) {
	at := time.Unix(100, 0)
	for name, invalidate := range map[string]func(*models.CollectedMeasurement){
		"missing job":         func(m *models.CollectedMeasurement) { m.JobID = uuid.Nil },
		"missing object type": func(m *models.CollectedMeasurement) { m.ObjectTypeId = uuid.Nil },
		"missing definition":  func(m *models.CollectedMeasurement) { m.PerformanceMeasurementDefinitionId = uuid.Nil },
		"missing addition":    func(m *models.CollectedMeasurement) { m.TimeAdded = nil },
		"empty addition":      func(m *models.CollectedMeasurement) { m.TimeAdded = &[]time.Time{} },
		"zero time":           func(m *models.CollectedMeasurement) { m.TimeAdded = &[]time.Time{{}} },
		"multiple additions":  func(m *models.CollectedMeasurement) { m.TimeAdded = &[]time.Time{at, at.Add(time.Minute)} },
		"both changes":        func(m *models.CollectedMeasurement) { m.TimeDeleted = &[]time.Time{at} },
		"missing removal":     func(m *models.CollectedMeasurement) { m.IsCurrentlyMeasured = false },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := configRepository(t)
			m := models.CollectedMeasurement{JobID: uuid.New(), CollectedMeasurement: pm.CollectedMeasurement{
				ObjectTypeId: uuid.New(), PerformanceMeasurementDefinitionId: uuid.New(),
				IsCurrentlyMeasured: true, TimeAdded: &[]time.Time{at},
			}}
			invalidate(&m)
			NewWithT(t).Expect(r.SaveCollectedMeasurement(t.Context(), m)).To(MatchError(repo.ErrInvalidCollectedMeasurement))
		})
	}
}

func TestListCollectedMeasurements(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	const query = "SELECT .* FROM collected_measurement WHERE .*job_id"
	columns := []string{"job_id", "object_type_id", "definition_id", "time_added", "time_deleted", "is_currently_measured"}
	job, object, definition := uuid.New(), uuid.New(), uuid.New()
	added, deleted := []time.Time{time.Unix(100, 0)}, []time.Time{time.Unix(200, 0)}
	pool.ExpectQuery(query).WithArgs(job).WillReturnRows(pool.NewRows(columns).
		AddRow(job, object, definition, &added, &deleted, false))
	history, err := r.ListCollectedMeasurements(t.Context(), job)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(history).To(Equal([]models.CollectedMeasurement{{JobID: job, CollectedMeasurement: pm.CollectedMeasurement{
		ObjectTypeId: object, PerformanceMeasurementDefinitionId: definition,
		TimeAdded: &added, TimeDeleted: &deleted, IsCurrentlyMeasured: false,
	}}}))

	pool.ExpectQuery(query).WithArgs(job).WillReturnRows(pool.NewRows(columns))
	history, err = r.ListCollectedMeasurements(t.Context(), job)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(history).To(BeEmpty())

	dbErr := errors.New("read failed")
	pool.ExpectQuery(query).WithArgs(job).WillReturnError(dbErr)
	_, err = r.ListCollectedMeasurements(t.Context(), job)
	g.Expect(err).To(MatchError(dbErr))

	pool.ExpectQuery(query).WithArgs(job).WillReturnRows(pool.NewRows(columns).AddRow(job, object, definition, &added, &deleted, "invalid"))
	_, err = r.ListCollectedMeasurements(t.Context(), job)
	g.Expect(err).To(HaveOccurred())
}
