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
	rows := pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension"})
	for _, id := range ids {
		rows.AddRow(id, int64(1), []byte(`{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpuUtilization"}}`), pm.ACTIVE, pm.RUNNING, false, nil)
	}
	return rows
}

func TestCreateJob(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	job := models.MeasurementJob{Definition: pm.MeasurementJobRequest{
		CollectionInterval:           300,
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
	}}
	id := uuid.New()
	// Omit the ID from the insert so PostgreSQL generates it.
	pool.ExpectQuery("INSERT INTO measurement_job").WithArgs(job.Definition, false, pm.ACTIVE, pm.RUNNING).
		WillReturnRows(jobRows(id))
	saved, err := r.CreateJob(t.Context(), job)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.ID).To(Equal(id))
	g.Expect(saved.Version).To(Equal(int64(1)))
	g.Expect(job.ID).To(Equal(uuid.Nil))

	failure := errors.New("insert failed")
	job.ID, job.Preinstalled = id, true
	pool.ExpectQuery("INSERT INTO measurement_job").WithArgs(job.Definition, id, true, pm.ACTIVE, pm.RUNNING).WillReturnError(failure)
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
		_, err := r.CreateJob(t.Context(), models.MeasurementJob{Definition: definition})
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
	request := repo.PageRequest{Filter: "(eq,state,ACTIVE)"}
	pool.ExpectQuery("SELECT .* FROM measurement_job .* ORDER BY .* LIMIT 101").WithArgs("ACTIVE").WillReturnRows(jobRows(ids...))
	page, err := r.ListJobs(t.Context(), request)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(page.Items).To(HaveLen(100))
	g.Expect(page.Next).ToNot(BeEmpty())
	request.Next = page.Next
	pool.ExpectQuery("SELECT .* FROM measurement_job .* ORDER BY .* LIMIT 101").WithArgs("ACTIVE", ids[99]).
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
	for _, filter := range []string{
		"broken", "(eq,unknown,name)", "(eq,state/name,x)", "(eq,state,)", "(eq,state,ACTIVE,FAILED)",
		"(eq,preinstalledJob,maybe)", "(eq,collectionInterval,abc)", "(gt,preinstalledJob,true)",
		"(eq,performanceMeasurementJobId,invalid)", "(eq,resourceScopeCriteria/unknown,x)",
		"(eq,extensions,value)", "(eq,measurementSelectionCriteria/a/b,x)", "(cont,collectionInterval,5)",
	} {
		_, err := r.ListJobs(t.Context(), repo.PageRequest{Filter: filter})
		g.Expect(err).To(MatchError(repo.ErrInvalidJobFilter), filter)
	}
	for _, marker := range []string{"!!!", "YWJj", "AAAAAAAAAAAAAAAAAAAAAA\n"} {
		_, err := r.ListJobs(t.Context(), repo.PageRequest{Next: marker})
		g.Expect(err).To(MatchError(repo.ErrInvalidPageMarker))
	}
}

func TestListJobsBindsStoredFieldFilters(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	interval := []string{"collectionInterval"}
	for _, tc := range []struct {
		filter    string
		predicate string
		args      []any
	}{
		{"(eq,performanceMeasurementJobId," + id.String() + ")", `"id" =`, []any{id}},
		{"(neq,status,FAILED)", `"status" <>`, []any{"FAILED"}},
		{"(in,state,ACTIVE,DEPRECATED)", `"state" IN`, []any{"ACTIVE", "DEPRECATED"}},
		{"(nin,preinstalledJob,true,false)", `"preinstalled" NOT IN`, []any{true, false}},
		{"(lt,collectionInterval,60)", " < ", []any{interval, int64(60)}},
		{"(lte,collectionInterval,60)", " <= ", []any{interval, int64(60)}},
		{"(gt,collectionInterval,60)", " > ", []any{interval, int64(60)}},
		{"(gte,collectionInterval,60)", " >= ", []any{interval, int64(60)}},
		{"(cont,consumerPerformanceJobId,'east region')", "strpos", []any{[]string{"consumerPerformanceJobId"}, "east region"}},
		{"(ncont,measurementSelectionCriteria/measurementName,memory)", "NOT .*strpos", []any{[]string{"measurementSelectionCriteria", "measurementName"}, "memory"}},
		{"(eq,resourceScopeCriteria/nodeClusterId," + id.String() + ")", "#>>", []any{[]string{"resourceScopeCriteria", "nodeClusterId"}, id.String()}},
		{"(eq,extensions/owner/region,east)", "#>", []any{[]string{"extensions", "owner", "region"}, "east"}},
		{"(eq,extensions/enabled,true)", "jsonb_typeof", []any{[]string{"extensions", "enabled"}, []string{"extensions", "enabled"}, "true", "true"}},
		{"(gt,extensions/weight,9)", "jsonb_typeof", []any{[]string{"extensions", "weight"}, []string{"extensions", "weight"}, "9", "9"}},
		{"(cont,extensions/owner,east)", "strpos", []any{[]string{"extensions", "owner"}, "east"}},
	} {
		pool.ExpectQuery("SELECT .* FROM measurement_job WHERE .*" + tc.predicate).WithArgs(tc.args...).WillReturnRows(jobRows())
		page, err := r.ListJobs(t.Context(), repo.PageRequest{Filter: tc.filter})
		g.Expect(err).ToNot(HaveOccurred(), tc.filter)
		g.Expect(page.Items).To(BeEmpty())
		g.Expect(page.Next).To(BeEmpty())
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

	rows := jobRows().AddRow(id, int64(1), []byte(`{"collectionInterval": "not an integer"}`), pm.ACTIVE, pm.RUNNING, false, nil)
	pool.ExpectQuery("SELECT .* FROM measurement_job").WillReturnRows(rows)
	_, err = r.ListJobs(t.Context(), repo.PageRequest{})
	g.Expect(err).To(MatchError(ContainSubstring("decode job definition")))
}
