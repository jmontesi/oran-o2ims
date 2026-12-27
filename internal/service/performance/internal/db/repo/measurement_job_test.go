/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	. "github.com/onsi/gomega"
	"github.com/pashagolub/pgxmock/v6"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

func testJobDefinition() pm.MeasurementJobRequest {
	return pm.MeasurementJobRequest{
		CollectionInterval:           300,
		MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"},
	}
}

func lifecycleRow(id uuid.UUID, version int64, state pm.JobState, status pm.JobStatus, preinstalled bool,
	suspension *pm.MeasurementJobSuspendRequest, lastActive *time.Time) *pgxmock.Rows {
	var suspensionJSON []byte
	if suspension != nil {
		suspensionJSON, _ = json.Marshal(suspension)
	}
	return pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"}).
		AddRow(id, version, []byte(`{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpuUtilization"}}`),
			state, status, preinstalled, suspensionJSON, lastActive)
}

func expectJobUpdate(pool pgxmock.PgxPoolIface, id uuid.UUID, current, updated *pgxmock.Rows, now time.Time) {
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).WillReturnRows(current)
	pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").WillReturnRows(pool.NewRows([]string{"now"}).AddRow(now))
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), id).
		WillReturnRows(updated)
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
}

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

func TestUpdateJobTransitions(t *testing.T) {
	id := uuid.New()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	stopped := now.Add(-time.Hour)
	window := &pm.MeasurementJobSuspendRequest{StartTime: &now}

	tests := []struct {
		name     string
		version  int64
		current  *pgxmock.Rows
		desired  models.MeasurementJob
		updated  *pgxmock.Rows
		expected models.MeasurementJob
	}{
		{
			name:    "evaluation updates status",
			version: 1,
			current: lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil),
			desired: models.MeasurementJob{ID: id, Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.DEGRADED},
			updated: lifecycleRow(id, 2, pm.ACTIVE, pm.DEGRADED, false, nil, nil),
			expected: models.MeasurementJob{ID: id, Version: 2, Definition: testJobDefinition(),
				State: pm.ACTIVE, Status: pm.DEGRADED},
		},
		{
			name:    "suspend records the actual stop time",
			version: 1,
			current: lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil),
			desired: models.MeasurementJob{ID: id, Definition: testJobDefinition(), State: pm.SUSPENDED, Status: pm.IDLE},
			updated: lifecycleRow(id, 2, pm.SUSPENDED, pm.IDLE, false, nil, &now),
			expected: models.MeasurementJob{ID: id, Version: 2, Definition: testJobDefinition(),
				State: pm.SUSPENDED, Status: pm.IDLE, LastActiveAt: &now},
		},
		{
			name:    "a repeated suspension preserves the stop time",
			version: 3,
			current: lifecycleRow(id, 3, pm.SUSPENDED, pm.IDLE, false, nil, &stopped),
			desired: models.MeasurementJob{ID: id, Definition: testJobDefinition(), State: pm.SUSPENDED, Status: pm.IDLE, Suspension: window},
			updated: lifecycleRow(id, 4, pm.SUSPENDED, pm.IDLE, false, window, &stopped),
			expected: models.MeasurementJob{ID: id, Version: 4, Definition: testJobDefinition(),
				State: pm.SUSPENDED, Status: pm.IDLE, Suspension: window, LastActiveAt: &stopped},
		},
		{
			name:    "resume clears the window and stop time",
			version: 3,
			current: lifecycleRow(id, 3, pm.SUSPENDED, pm.IDLE, false, window, &stopped),
			desired: models.MeasurementJob{ID: id, Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.RUNNING},
			updated: lifecycleRow(id, 4, pm.ACTIVE, pm.RUNNING, false, nil, nil),
			expected: models.MeasurementJob{ID: id, Version: 4, Definition: testJobDefinition(),
				State: pm.ACTIVE, Status: pm.RUNNING},
		},
		{
			name:    "deprecation preserves the stop time",
			version: 3,
			current: lifecycleRow(id, 3, pm.SUSPENDED, pm.IDLE, false, window, &stopped),
			desired: models.MeasurementJob{ID: id, Definition: testJobDefinition(), State: pm.DEPRECATED, Status: pm.PENDINGDELETE},
			updated: lifecycleRow(id, 4, pm.DEPRECATED, pm.PENDINGDELETE, false, nil, &stopped),
			expected: models.MeasurementJob{ID: id, Version: 4, Definition: testJobDefinition(),
				State: pm.DEPRECATED, Status: pm.PENDINGDELETE, LastActiveAt: &stopped},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			expectJobUpdate(pool, id, tt.current, tt.updated, now)
			saved, err := r.UpdateJob(t.Context(), tt.desired, tt.version)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(*saved).To(Equal(tt.expected))
		})
	}
}

func TestUpdateJobRejectsStaleVersion(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(lifecycleRow(id, 2, pm.ACTIVE, pm.RUNNING, false, nil, nil))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.UpdateJob(t.Context(), models.MeasurementJob{ID: id, Definition: testJobDefinition(), State: pm.SUSPENDED, Status: pm.IDLE}, 1)
	g.Expect(err).To(MatchError(repo.ErrPreconditionFailed))
}

func TestUpdateJobRequiresExistingJob(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).WillReturnRows(jobRows())
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.UpdateJob(t.Context(), models.MeasurementJob{ID: id, Definition: testJobDefinition()})
	g.Expect(err).To(MatchError(svcutils.ErrNotFound))
}

func TestUpdateJobRejectsInvalidTransitions(t *testing.T) {
	start := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	end := start.Add(-time.Hour)
	invalidWindow := &pm.MeasurementJobSuspendRequest{StartTime: &start, EndTime: &end}
	tests := []struct {
		name    string
		state   pm.JobState
		status  pm.JobStatus
		desired models.MeasurementJob
	}{
		{
			name:    "active cannot be deprecated",
			state:   pm.ACTIVE,
			status:  pm.RUNNING,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.DEPRECATED, Status: pm.PENDINGDELETE},
		},
		{
			name:    "deprecated is terminal",
			state:   pm.DEPRECATED,
			status:  pm.PENDINGDELETE,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.RUNNING},
		},
		{
			name:    "suspend requires idle status",
			state:   pm.ACTIVE,
			status:  pm.RUNNING,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.SUSPENDED, Status: pm.RUNNING},
		},
		{
			name:    "resume requires running status",
			state:   pm.SUSPENDED,
			status:  pm.IDLE,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.DEGRADED},
		},
		{
			name:    "window must end after it starts",
			state:   pm.ACTIVE,
			status:  pm.RUNNING,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.RUNNING, Suspension: invalidWindow},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			id := uuid.New()
			tt.desired.ID = id
			pool.ExpectBegin()
			pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
				WillReturnRows(lifecycleRow(id, 1, tt.state, tt.status, false, nil, nil))
			pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").WillReturnRows(pool.NewRows([]string{"now"}).AddRow(start))
			pool.ExpectRollback()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

			_, err := r.UpdateJob(t.Context(), tt.desired)
			g.Expect(err).To(MatchError(repo.ErrInvalidJobTransition))
		})
	}
}

func TestUpdateJobProtectsPreinstalledJobs(t *testing.T) {
	id := uuid.New()
	tests := []struct {
		name    string
		clock   bool
		desired models.MeasurementJob
	}{
		{
			name:    "suspend",
			clock:   true,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.SUSPENDED, Status: pm.IDLE, Preinstalled: true},
		},
		{
			name:    "deprecate",
			clock:   true,
			desired: models.MeasurementJob{Definition: testJobDefinition(), State: pm.DEPRECATED, Status: pm.PENDINGDELETE, Preinstalled: true},
		},
		{
			name: "definition change",
			desired: models.MeasurementJob{
				Definition:   pm.MeasurementJobRequest{CollectionInterval: 60, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "other"}},
				State:        pm.ACTIVE,
				Status:       pm.RUNNING,
				Preinstalled: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			tt.desired.ID = id
			pool.ExpectBegin()
			pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
				WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, true, nil, nil))
			if tt.clock {
				pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").
					WillReturnRows(pool.NewRows([]string{"now"}).AddRow(time.Now()))
			}
			pool.ExpectRollback()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

			_, err := r.UpdateJob(t.Context(), tt.desired)
			g.Expect(err).To(MatchError(repo.ErrPreinstalledJob))
		})
	}
}

func TestUpdateJobAllowsPreinstalledStatusUpdates(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	expectJobUpdate(pool, id,
		lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, true, nil, nil),
		lifecycleRow(id, 2, pm.ACTIVE, pm.DEGRADED, true, nil, nil), now)

	saved, err := r.UpdateJob(t.Context(), models.MeasurementJob{
		ID: id, Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.DEGRADED, Preinstalled: true,
	}, 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Status).To(Equal(pm.DEGRADED))
	g.Expect(saved.Version).To(Equal(int64(2)))
}

func TestUpdateJobRejectsDefinitionChange(t *testing.T) {
	id := uuid.New()
	tests := []struct {
		name    string
		desired models.MeasurementJob
	}{
		{
			name: "definition",
			desired: models.MeasurementJob{
				Definition: pm.MeasurementJobRequest{CollectionInterval: 60, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "other"}},
				State:      pm.ACTIVE,
				Status:     pm.RUNNING,
			},
		},
		{
			name: "preinstalled flag",
			desired: models.MeasurementJob{
				Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.RUNNING, Preinstalled: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			tt.desired.ID = id
			pool.ExpectBegin()
			pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
				WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil))
			pool.ExpectRollback()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

			_, err := r.UpdateJob(t.Context(), tt.desired)
			g.Expect(err).To(MatchError(repo.ErrJobDefinitionChanged))
		})
	}
}

func TestUpdateJobRollsBackOnFailure(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	failure := errors.New("update failed")
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil))
	pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").
		WillReturnRows(pool.NewRows([]string{"now"}).AddRow(time.Now()))
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), id).
		WillReturnError(failure)
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.UpdateJob(t.Context(), models.MeasurementJob{
		ID: id, Definition: testJobDefinition(), State: pm.SUSPENDED, Status: pm.IDLE,
	})
	g.Expect(err).To(MatchError(failure))
}

func addLifecycleRow(rows *pgxmock.Rows, id uuid.UUID, version int64, state pm.JobState, status pm.JobStatus,
	suspension *pm.MeasurementJobSuspendRequest, lastActive *time.Time) {
	var suspensionJSON []byte
	if suspension != nil {
		suspensionJSON, _ = json.Marshal(suspension)
	}
	rows.AddRow(id, version, []byte(`{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpuUtilization"}}`),
		state, status, false, suspensionJSON, lastActive)
}

func TestApplyDueJobTransitions(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	startPast := now.Add(-time.Hour)
	endPast := now.Add(-time.Minute)
	endFuture := now.Add(time.Hour)
	activeDue := uuid.New()
	missed := uuid.New()
	resumeDue := uuid.New()
	notYet := uuid.New()

	rows := pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"})
	addLifecycleRow(rows, activeDue, 1, pm.ACTIVE, pm.RUNNING, &pm.MeasurementJobSuspendRequest{StartTime: &startPast}, nil)
	addLifecycleRow(rows, missed, 1, pm.ACTIVE, pm.RUNNING, &pm.MeasurementJobSuspendRequest{StartTime: &startPast, EndTime: &endPast}, nil)
	addLifecycleRow(rows, resumeDue, 3, pm.SUSPENDED, pm.IDLE, &pm.MeasurementJobSuspendRequest{StartTime: &startPast, EndTime: &endPast}, &startPast)
	addLifecycleRow(rows, notYet, 1, pm.SUSPENDED, pm.IDLE, &pm.MeasurementJobSuspendRequest{StartTime: &startPast, EndTime: &endFuture}, &startPast)
	// An ACTIVE job with only an end time is not auto-suspended.
	addLifecycleRow(rows, uuid.New(), 1, pm.ACTIVE, pm.RUNNING, &pm.MeasurementJobSuspendRequest{EndTime: &endPast}, nil)

	suspended := &pm.MeasurementJobSuspendRequest{StartTime: &startPast}
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").WillReturnRows(pool.NewRows([]string{"now"}).AddRow(now))
	pool.ExpectQuery("SELECT .* FROM measurement_job").WillReturnRows(rows)
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), activeDue).
		WillReturnRows(lifecycleRow(activeDue, 2, pm.SUSPENDED, pm.IDLE, false, suspended, &now))
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), resumeDue).
		WillReturnRows(lifecycleRow(resumeDue, 4, pm.ACTIVE, pm.RUNNING, false, nil, nil))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	count, err := r.ApplyDueJobTransitions(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(count).To(Equal(2))
}

func TestApplyDueJobTransitionsSkipsInvalidRows(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	startPast := now.Add(-time.Hour)
	endBeforeStart := now.Add(-2 * time.Hour)
	valid := uuid.New()
	malformed := uuid.New()

	rows := pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"})
	addLifecycleRow(rows, valid, 1, pm.ACTIVE, pm.RUNNING, &pm.MeasurementJobSuspendRequest{StartTime: &startPast}, nil)
	addLifecycleRow(rows, malformed, 3, pm.SUSPENDED, pm.IDLE,
		&pm.MeasurementJobSuspendRequest{StartTime: &startPast, EndTime: &endBeforeStart}, &startPast)

	suspended := &pm.MeasurementJobSuspendRequest{StartTime: &startPast}
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").WillReturnRows(pool.NewRows([]string{"now"}).AddRow(now))
	pool.ExpectQuery("SELECT .* FROM measurement_job").WillReturnRows(rows)
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), valid).
		WillReturnRows(lifecycleRow(valid, 2, pm.SUSPENDED, pm.IDLE, false, suspended, &now))
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	count, err := r.ApplyDueJobTransitions(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(count).To(Equal(1))
}

func TestApplyDueJobTransitionsRollsBackOnFailure(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	startPast := now.Add(-time.Hour)
	id := uuid.New()
	failure := errors.New("update failed")

	rows := pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"})
	addLifecycleRow(rows, id, 1, pm.ACTIVE, pm.RUNNING, &pm.MeasurementJobSuspendRequest{StartTime: &startPast}, nil)

	pool.ExpectBegin()
	pool.ExpectQuery("SELECT CURRENT_TIMESTAMP").WillReturnRows(pool.NewRows([]string{"now"}).AddRow(now))
	pool.ExpectQuery("SELECT .* FROM measurement_job").WillReturnRows(rows)
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), pgxmock.AnyArg(), id).
		WillReturnError(failure)
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	count, err := r.ApplyDueJobTransitions(t.Context())
	g.Expect(err).To(MatchError(failure))
	g.Expect(count).To(BeZero())
}

func TestUpdateJobTreatsEmptyAndOmittedExtensionsAsEqual(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	definition := []byte(`{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpuUtilization"},"extensions":{}}`)
	current := pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"}).
		AddRow(id, int64(1), definition, pm.ACTIVE, pm.RUNNING, false, nil, nil)
	expectJobUpdate(pool, id, current, lifecycleRow(id, 2, pm.ACTIVE, pm.DEGRADED, false, nil, nil), now)

	saved, err := r.UpdateJob(t.Context(), models.MeasurementJob{
		ID: id, Definition: testJobDefinition(), State: pm.ACTIVE, Status: pm.DEGRADED,
	}, 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Status).To(Equal(pm.DEGRADED))
}

const (
	defBase = `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"}}`
	defSite = `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"site":{"name":"east","rack":"A"}}}`
)

func definitionRow(id uuid.UUID, version int64, definition string) *pgxmock.Rows {
	return pgxmock.NewRows([]string{"id", "version", "definition", "state", "status", "preinstalled", "suspension", "last_active_at"}).
		AddRow(id, version, []byte(definition), pm.ACTIVE, pm.RUNNING, false, nil, nil)
}

func expectJobPatch(pool pgxmock.PgxPoolIface, id uuid.UUID, current, updated *pgxmock.Rows, written ...*pm.MeasurementJobRequest) {
	var definitionArg pgxmock.Argument = pgxmock.AnyArg()
	if len(written) > 0 {
		target := written[0]
		definitionArg = pgxmock.ArgumentFunc(func(v any) bool {
			definition, ok := v.(pm.MeasurementJobRequest)
			if ok {
				*target = definition
			}
			return ok
		})
	}
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).WillReturnRows(current)
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(definitionArg, pgxmock.AnyArg(), id).
		WillReturnRows(updated)
	pool.ExpectCommit()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)
}

func TestPatchJobMergesDefinition(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	merged := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"site":{"name":"east","rack":"B"}}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, defSite),
		definitionRow(id, 2, merged),
		&written)

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":{"site":{"rack":"B"}}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	site := (*saved.Definition.Extensions)["site"].(map[string]any)
	g.Expect(site).To(Equal(map[string]any{"name": "east", "rack": "B"}))
	writtenSite := (*written.Extensions)["site"].(map[string]any)
	g.Expect(writtenSite).To(Equal(map[string]any{"name": "east", "rack": "B"}))
}

func TestPatchJobRemovesNullKeysAndPreservesOmitted(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"a":1,"b":2}}`
	updated := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"a":1}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, current),
		definitionRow(id, 2, updated),
		&written)

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":{"b":null}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(*saved.Definition.Extensions).To(Equal(map[string]any{"a": json.Number("1")}))
	g.Expect(*written.Extensions).To(Equal(map[string]any{"a": json.Number("1")}))
}

func TestPatchJobPreservesLargeNumbers(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"id":9007199254740993}}`
	updated := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"id":9007199254740993,"other":"x"}}`
	expectJobPatch(pool, id,
		definitionRow(id, 1, current),
		definitionRow(id, 2, updated))

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":{"other":"x"}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect((*saved.Definition.Extensions)["id"]).To(Equal(json.Number("9007199254740993")))
	g.Expect((*saved.Definition.Extensions)["other"]).To(Equal("x"))
}

func TestPatchJobNoOpPreservesVersion(t *testing.T) {
	for _, patch := range []string{`{}`, `{"collectionInterval":300}`} {
		t.Run(patch, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			id := uuid.New()
			pool.ExpectBegin()
			pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
				WillReturnRows(definitionRow(id, 1, defBase))
			pool.ExpectCommit()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

			saved, err := r.PatchJob(t.Context(), id, json.RawMessage(patch), 1)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(saved.Version).To(Equal(int64(1)))
		})
	}
}

func TestPatchJobRejectsInvalidPatch(t *testing.T) {
	for _, patch := range []string{`null`, `[]`, `{`, `{} {}`} {
		t.Run(patch, func(t *testing.T) {
			g := NewWithT(t)
			r, _ := configRepository(t)
			_, err := r.PatchJob(t.Context(), uuid.New(), json.RawMessage(patch))
			g.Expect(err).To(MatchError(repo.ErrInvalidJobPatch))
		})
	}
}

func TestPatchJobRejectsUnknownAndLifecycleFields(t *testing.T) {
	patches := []string{
		`{"state":"SUSPENDED"}`,
		`{"state":null}`,
		`{"id":"11111111-1111-1111-1111-111111111111"}`,
		`{"version":2}`,
		`{"unknown":1}`,
		`{"collectioninterval":600}`,
		`{"CollectionInterval":600}`,
		`{"resourceScopeCriteria":{"unknown":true}}`,
		`{"resourceScopeCriteria":{"unknown":null}}`,
	}
	for _, patch := range patches {
		t.Run(patch, func(t *testing.T) {
			g := NewWithT(t)
			// No database expectations: any query would fail the test, proving
			// the forbidden key is rejected before the transaction.
			r, _ := configRepository(t)
			_, err := r.PatchJob(t.Context(), uuid.New(), json.RawMessage(patch), 1)
			g.Expect(errors.Is(err, repo.ErrInvalidJobPatch)).To(BeTrue(), "%v", err)
		})
	}
}

func TestPatchJobRejectsInvalidDefinition(t *testing.T) {
	patches := []string{
		`{"collectionInterval":0}`,
		`{"collectionInterval":null}`,
		`{"measurementSelectionCriteria":null}`,
	}
	for _, patch := range patches {
		t.Run(patch, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			id := uuid.New()
			pool.ExpectBegin()
			pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
				WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil))
			pool.ExpectRollback()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

			_, err := r.PatchJob(t.Context(), id, json.RawMessage(patch), 1)
			g.Expect(errors.Is(err, repo.ErrInvalidJobDefinition)).To(BeTrue(), "%v", err)
		})
	}
}

func TestPatchJobRejectsPreinstalled(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, true, nil, nil))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"collectionInterval":600}`), 1)
	g.Expect(errors.Is(err, repo.ErrPreinstalledJob)).To(BeTrue(), "%v", err)
}

func TestPatchJobRejectsStaleVersion(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(lifecycleRow(id, 2, pm.ACTIVE, pm.RUNNING, false, nil, nil))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"collectionInterval":600}`), 1)
	g.Expect(errors.Is(err, repo.ErrPreconditionFailed)).To(BeTrue(), "%v", err)
}

func TestPatchJobRequiresExistingJob(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).WillReturnRows(jobRows())
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"collectionInterval":600}`), 1)
	g.Expect(errors.Is(err, svcutils.ErrNotFound)).To(BeTrue(), "%v", err)
}

func TestPatchJobRollsBackOnFailure(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	failure := errors.New("update failed")
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil))
	pool.ExpectQuery("UPDATE measurement_job").
		WithArgs(pgxmock.AnyArg(), pgxmock.AnyArg(), id).
		WillReturnError(failure)
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"collectionInterval":600}`), 1)
	g.Expect(err).To(MatchError(failure))
}

func TestPatchJobRemovesEmptyExtensions(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, current),
		definitionRow(id, 2, defBase),
		&written)

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":null}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	g.Expect(written.Extensions).To(BeNil())
}

func TestPatchJobAddsEmptyExtensions(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	updated := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, defBase),
		definitionRow(id, 2, updated),
		&written)

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":{}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	g.Expect(written.Extensions).ToNot(BeNil())
	g.Expect(*written.Extensions).To(BeEmpty())
}

func TestPatchJobNoOpWithEquivalentNumbers(t *testing.T) {
	current := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"n":1000}}`
	for _, patch := range []string{`{"collectionInterval":300.0}`, `{"extensions":{"n":1e3}}`} {
		t.Run(patch, func(t *testing.T) {
			g := NewWithT(t)
			r, pool := configRepository(t)
			id := uuid.New()
			pool.ExpectBegin()
			pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
				WillReturnRows(definitionRow(id, 1, current))
			pool.ExpectCommit()
			pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

			saved, err := r.PatchJob(t.Context(), id, json.RawMessage(patch), 1)
			g.Expect(err).ToNot(HaveOccurred())
			g.Expect(saved.Version).To(Equal(int64(1)))
		})
	}
}

func TestPatchJobPreservesLargeNumberFromPatch(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"other":"x"}}`
	updated := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"id":9007199254740993,"other":"x"}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, current),
		definitionRow(id, 2, updated),
		&written)

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":{"id":9007199254740993}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	g.Expect((*written.Extensions)["id"]).To(Equal(json.Number("9007199254740993")))
}

func TestPatchJobReplacesArrays(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	current := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"racks":["A","B"]}}`
	updated := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"cpu"},"extensions":{"racks":["C"]}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, current),
		definitionRow(id, 2, updated),
		&written)

	saved, err := r.PatchJob(t.Context(), id, json.RawMessage(`{"extensions":{"racks":["C"]}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	g.Expect((*written.Extensions)["racks"]).To(Equal([]any{"C"}))
}

func TestPatchJobPreservesSelectionCriteriaKeys(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	updated := `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementGroup":"cpu","measurementName":"cpu"}}`
	var written pm.MeasurementJobRequest
	expectJobPatch(pool, id,
		definitionRow(id, 1, defBase),
		definitionRow(id, 2, updated),
		&written)

	saved, err := r.PatchJob(t.Context(), id,
		json.RawMessage(`{"measurementSelectionCriteria":{"measurementGroup":"cpu","measurementName":"cpu"}}`), 1)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(saved.Version).To(Equal(int64(2)))
	g.Expect(written.MeasurementSelectionCriteria).To(Equal(pm.MeasurementSelectionCriteria{
		"measurementGroup": "cpu", "measurementName": "cpu",
	}))
}

func TestPatchJobRejectsNonStringSelectionCriteria(t *testing.T) {
	g := NewWithT(t)
	r, pool := configRepository(t)
	id := uuid.New()
	pool.ExpectBegin()
	pool.ExpectQuery("SELECT .* FROM measurement_job").WithArgs(id).
		WillReturnRows(lifecycleRow(id, 1, pm.ACTIVE, pm.RUNNING, false, nil, nil))
	pool.ExpectRollback()
	pool.ExpectRollback().WillReturnError(pgx.ErrTxClosed)

	_, err := r.PatchJob(t.Context(), id,
		json.RawMessage(`{"measurementSelectionCriteria":{"unknown":true}}`), 1)
	g.Expect(errors.Is(err, repo.ErrInvalidJobDefinition)).To(BeTrue(), "%v", err)
}
