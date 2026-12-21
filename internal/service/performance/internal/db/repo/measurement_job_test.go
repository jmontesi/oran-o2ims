/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func jobRows(ids ...uuid.UUID) *pgxmock.Rows {
	rows := pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"})
	for _, id := range ids {
		rows.AddRow(id, int64(1), []byte(`{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpuUtilization"}}`), pm.ACTIVE, pm.RUNNING, false, nil, nil)
	}
	return rows
}

func TestCreateJob(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	job := models.MeasurementJob{ID: uuid.New(), Definition: pm.MeasurementJobRequest{
		CollectionInterval:           300,
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
	}}
	pool.ExpectQuery("INSERT INTO measurement_job").WithArgs(job.Definition, job.ID, false, pm.ACTIVE, pm.RUNNING).
		WillReturnRows(jobRows(job.ID))
	saved, err := r.CreateJob(t.Context(), job)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.ID).To(Equal(job.ID))
	g.Expect(saved.Version).To(Equal(int64(1)))
	job.ID = uuid.Nil
	_, err = r.CreateJob(t.Context(), job)
	g.Expect(err).To(MatchError(repo.ErrInvalidJobDefinition))

	failure := errors.New("insert failed")
	job.ID, job.Preinstalled = uuid.New(), true
	pool.ExpectQuery("INSERT INTO measurement_job").WithArgs(job.Definition, job.ID, true, pm.ACTIVE, pm.RUNNING).WillReturnError(failure)
	_, err = r.CreateJob(t.Context(), job)
	g.Expect(err).To(MatchError(failure))
}

func TestCreateJobRejectsInvalidDefinition(t *testing.T) {
	g := NewWithT(t)
	r, _ := configRepository(t)
	for _, definition := range []pm.MeasurementJobRequest{
		{CollectionInterval: 0, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{}},
		{CollectionInterval: -1, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{}},
		{CollectionInterval: 300},
	} {
		_, err := r.CreateJob(t.Context(), models.MeasurementJob{ID: uuid.New(), Definition: definition})
		g.Expect(err).To(MatchError(repo.ErrInvalidJobDefinition))
	}
}

func TestGetJob(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(jobRows(id))
	job, err := r.GetJob(t.Context(), id)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(job.ID).To(Equal(id))

	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).WillReturnRows(jobRows())
	_, err = r.GetJob(t.Context(), id)
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))
}

func TestListJobs(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	ids := make([]uuid.UUID, 101)
	for i := range ids {
		ids[i][15] = byte(i + 1)
	}
	request := repo.PageRequest{}
	pool.ExpectQuery("SELECT .* FROM measurement_job ORDER BY .* LIMIT 101").WillReturnRows(jobRows(ids...))
	page, err := r.ListJobs(t.Context(), request)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(page.Items).To(HaveLen(100))
	g.Expect(page.Next).ToNot(BeEmpty())
	request.Next = page.Next
	pool.ExpectQuery("SELECT .* FROM measurement_job .* ORDER BY .* LIMIT 101").WithArgs(ids[99]).
		WillReturnRows(jobRows(ids[100]))
	page, err = r.ListJobs(t.Context(), request)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(page.Items).To(HaveLen(1))
	g.Expect(page.Items[0].ID).To(Equal(ids[100]))
	g.Expect(page.Next).To(BeEmpty())

	failure := errors.New("query failed")
	pool.ExpectQuery("SELECT .* FROM measurement_job").WillReturnError(failure)
	_, err = r.ListJobs(t.Context(), repo.PageRequest{})
	g.Expect(err).To(MatchError(failure))
}

func TestListJobsRejectsInvalidInput(t *testing.T) {
	g := NewWithT(t)
	r, _ := configRepository(t)
	_, err := r.ListJobs(t.Context(), repo.PageRequest{Filter: "(eq,state,ACTIVE)"})
	g.Expect(err).To(MatchError(repo.ErrInvalidJobFilter))
	for _, marker := range []string{"!!!", "YWJj", "AAAAAAAAAAAAAAAAAAAAAA\n"} {
		_, err := r.ListJobs(t.Context(), repo.PageRequest{Next: marker})
		g.Expect(err).To(MatchError(repo.ErrInvalidPageMarker))
	}
}

func TestReadJobRejectsMalformedRows(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(pool.NewRows([]string{"id"}).AddRow(id))
	_, err := r.GetJob(t.Context(), id)
	g.Expect(err).To(MatchError(ContainSubstring("scan measurement job")))

	rows := jobRows().AddRow(id, int64(1), []byte(`{"collectionInterval": "not an integer"}`), pm.ACTIVE, pm.RUNNING, false, nil, nil)
	pool.ExpectQuery("SELECT .* FROM measurement_job").WillReturnRows(rows)
	_, err = r.ListJobs(t.Context(), repo.PageRequest{})
	g.Expect(err).To(MatchError(ContainSubstring("decode job definition")))
}
