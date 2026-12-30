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
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func TestInitializePreinstalledJobs(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)

	job := models.MeasurementJob{
		ID:           uuid.New(),
		Version:      7,
		Definition:   testJobDefinition(),
		State:        pm.SUSPENDED,
		Status:       pm.IDLE,
		Preinstalled: false,
		Suspension:   &pm.MeasurementJobSuspendRequest{},
		LastActiveAt: new(time.Time),
	}
	pool.ExpectExec("(?s)INSERT INTO measurement_job.*ON CONFLICT .* DO UPDATE").
		WithArgs(job.ID, job.Definition, pm.ACTIVE, pm.RUNNING, true).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	g.Expect(r.InitializePreinstalledJobs(t.Context(), []models.MeasurementJob{job})).To(Succeed())

	// Empty input is a no-op.
	g.Expect(r.InitializePreinstalledJobs(t.Context(), nil)).To(Succeed())
	g.Expect(r.InitializePreinstalledJobs(t.Context(), []models.MeasurementJob{})).To(Succeed())

	failure := errors.New("insert failed")
	pool.ExpectExec("(?s)INSERT INTO measurement_job.*ON CONFLICT .* DO UPDATE").
		WithArgs(job.ID, job.Definition, pm.ACTIVE, pm.RUNNING, true).
		WillReturnError(failure)
	err := r.InitializePreinstalledJobs(t.Context(), []models.MeasurementJob{job})
	g.Expect(err).To(HaveOccurred())
	g.Expect(errors.Is(err, failure)).To(BeTrue())
	g.Expect(err.Error()).To(ContainSubstring("initialize preinstalled jobs"))
}

func TestInitializePreinstalledJobsCanonicalizesExtensions(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)

	empty := map[string]any{}
	job := models.MeasurementJob{ID: uuid.New(), Definition: testJobDefinition()}
	job.Definition.Extensions = &empty
	canonical := job.Definition
	canonical.Extensions = nil

	pool.ExpectExec("(?s)INSERT INTO measurement_job.*ON CONFLICT .* DO UPDATE").
		WithArgs(job.ID, canonical, pm.ACTIVE, pm.RUNNING, true).
		WillReturnResult(pgxmock.NewResult("INSERT", 1))
	g.Expect(r.InitializePreinstalledJobs(t.Context(), []models.MeasurementJob{job})).To(Succeed())
}

func TestInitializePreinstalledJobsSortsIDs(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)

	low := models.MeasurementJob{ID: uuid.UUID{1}, Definition: testJobDefinition()}
	high := models.MeasurementJob{ID: uuid.UUID{2}, Definition: testJobDefinition()}
	pool.ExpectExec("(?s)INSERT INTO measurement_job.*ON CONFLICT .* DO UPDATE").
		WithArgs(
			low.ID, low.Definition, pm.ACTIVE, pm.RUNNING, true,
			high.ID, high.Definition, pm.ACTIVE, pm.RUNNING, true,
		).
		WillReturnResult(pgxmock.NewResult("INSERT", 2))

	// Supply the IDs in reverse order. The insert must still use a stable
	// order so concurrent initializers cannot deadlock on key locks.
	g.Expect(r.InitializePreinstalledJobs(t.Context(), []models.MeasurementJob{high, low})).To(Succeed())
}

func TestInitializePreinstalledJobsRejectsInvalidInput(t *testing.T) {
	duplicateID := uuid.New()
	cases := map[string][]models.MeasurementJob{
		"nil ID": {
			{Definition: testJobDefinition()},
		},
		"zero interval": {
			{ID: uuid.New(), Definition: pm.MeasurementJobRequest{
				MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{},
			}},
		},
		"nil selection criteria": {
			{ID: uuid.New(), Definition: pm.MeasurementJobRequest{CollectionInterval: 300}},
		},
		"duplicate IDs": {
			{ID: duplicateID, Definition: testJobDefinition()},
			{ID: duplicateID, Definition: testJobDefinition()},
		},
	}

	for name, jobs := range cases {
		t.Run(name, func(t *testing.T) {
			g := NewWithT(t)
			r, _ := configRepository(t)
			err := r.InitializePreinstalledJobs(t.Context(), jobs)
			g.Expect(err).To(MatchError(repo.ErrInvalidJobDefinition))
		})
	}
}

func TestInitializePreinstalledJobsRejectsMixedBatchBeforeWriting(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	valid := models.MeasurementJob{ID: uuid.New(), Definition: testJobDefinition()}
	invalid := models.MeasurementJob{
		ID: uuid.New(),
		Definition: pm.MeasurementJobRequest{
			MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{},
		},
	}

	err := r.InitializePreinstalledJobs(t.Context(), []models.MeasurementJob{valid, invalid})
	g.Expect(err).To(MatchError(repo.ErrInvalidJobDefinition))
	g.Expect(pool.ExpectationsWereMet()).To(Succeed())
}
