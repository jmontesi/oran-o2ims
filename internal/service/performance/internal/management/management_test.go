/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package management

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	mockrepo "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

type catalog struct {
	pmdictionary.Catalog
	templates []models.MeasurementJob
	types     []pmdictionary.ObjectType
	err       error
}

func (c *catalog) TierZeroJobs(context.Context) ([]models.MeasurementJob, error) {
	return c.templates, c.err
}
func (c *catalog) ObjectTypes(context.Context) ([]pmdictionary.ObjectType, error) {
	return c.types, c.err
}
func (c *catalog) Select(context.Context, pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	return []pmdictionary.Entry{{}, {}}, c.err
}
func (c *catalog) Lookup(context.Context, uuid.UUID) (pmdictionary.Entry, error) {
	return pmdictionary.Entry{}, c.err
}

type scope struct {
	objects []resolver.Target
	err     error
}

func (s *scope) Resolve(context.Context, *pm.ResourceScopeCriteria, pmdictionary.Entry) ([]resolver.Target, error) {
	return s.objects, s.err
}

func TestTypedJobs(t *testing.T) {
	c := &catalog{}
	for _, class := range []string{pmdictionary.ClassClusterResource, pmdictionary.ClassNodeCluster, pmdictionary.ClassResource} {
		c.templates = append(c.templates, models.MeasurementJob{ID: uuid.New(), Preinstalled: true, State: pm.ACTIVE, Status: pm.RUNNING,
			Definition: pm.MeasurementJobRequest{CollectionInterval: 90, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{pmdictionary.SelectObjectClass: class}}})
		c.types = append(c.types, pmdictionary.ObjectType{Class: class, TypeID: uuid.New()})
	}
	c.types = append(c.types, pmdictionary.ObjectType{Class: pmdictionary.ClassClusterResource, TypeID: uuid.New()})
	targets := &scope{}
	s := Service{Catalog: c, Types: c, Resolver: targets}
	ctx := t.Context()
	rows, err := s.TierZero(ctx)
	if err != nil || len(rows) != 4 || rows[0].ID == rows[1].ID {
		t.Fatal(rows, err)
	}
	if *rows[0].Definition.ResourceScopeCriteria.ClusterResourceTypeId != c.types[0].TypeID || *rows[2].Definition.ResourceScopeCriteria.NodeClusterTypeId != c.types[1].TypeID || *rows[3].Definition.ResourceScopeCriteria.ResourceTypeId != c.types[2].TypeID {
		t.Fatal("incorrect scope")
	}
	job, err := s.Job(ctx, rows[0].ID)
	if err != nil || job.ID != rows[0].ID {
		t.Fatal(job, err)
	}
	if _, err = s.MutableJob(ctx, job.ID); err == nil {
		t.Fatal("editable preinstalled job")
	}
	if _, err = s.MutableJob(ctx, uuid.New()); !errors.Is(err, utils.ErrNotFound) {
		t.Fatal(err)
	}
	for range 2 {
		targets.objects = append(targets.objects, resolver.Target{Object: pm.MeasuredResource{ObjectId: uuid.New(), ObjectTypeId: c.types[0].TypeID, ObjectClass: pm.ObjectClass(c.types[0].Class)}})
	}
	out, err := s.Metadata(ctx, *job, Selection{})
	if err != nil || len(*out.MeasuredResources) != 2 || len(*out.QualifiedResourceTypes) != 1 || len(*out.CollectedMeasurements) != 0 {
		t.Fatal(out, err)
	}
	targets.objects = nil
	out, err = s.Metadata(ctx, *job, Selection{})
	if err != nil || len(*out.MeasuredResources) != 0 {
		t.Fatal(out, err)
	}
	targets.err = errors.New("unavailable inventory")
	if _, err = s.Metadata(ctx, *job, Selection{}); !errors.Is(err, targets.err) {
		t.Fatal(err)
	}
	targets.err = nil
	c.err = errors.New("unavailable catalog")
	if _, err = s.Metadata(ctx, *job, Selection{}); !errors.Is(err, c.err) {
		t.Fatal(err)
	}
	if _, _, err = s.Jobs(ctx, Selection{}); !errors.Is(err, c.err) {
		t.Fatal(err)
	}
	if _, err = s.Job(ctx, job.ID); !errors.Is(err, c.err) {
		t.Fatal(err)
	}
}

func TestStateChanges(t *testing.T) {
	ctx := t.Context()
	now := time.Now()
	job := models.MeasurementJob{ID: uuid.New(), Version: 9, State: pm.ACTIVE, Status: pm.DEGRADED}
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	s := Service{Repository: store}
	store.EXPECT().GetJob(ctx, job.ID).Return(&job, nil).AnyTimes()
	transition := func(action Action, window *pm.MeasurementJobSuspendRequest, expect models.MeasurementJob) {
		t.Helper()
		store.EXPECT().UpdateJob(ctx, expect, job.Version).Return(&expect, nil)
		if err := s.Transition(ctx, job.ID, action, window, now); err != nil {
			t.Fatal(err)
		}
	}
	start := now.Add(time.Hour)
	window := &pm.MeasurementJobSuspendRequest{StartTime: &start}
	next := job
	next.Suspension = window
	transition(Suspend, window, next)
	window.EndTime = &start
	if err := s.Transition(ctx, job.ID, Suspend, window, now); err == nil {
		t.Fatal("accepted empty window")
	}
	for _, status := range []pm.JobStatus{pm.RUNNING, pm.FAILED, pm.DEGRADED} {
		job.Status = status
		if err := s.Transition(ctx, job.ID, Deprecate, nil, now); err == nil {
			t.Fatal("deleted an active job")
		}
	}
	next.State, next.Status, next.Suspension = pm.SUSPENDED, pm.IDLE, nil
	transition(Suspend, nil, next)
	job = next
	if err := s.Transition(ctx, job.ID, Suspend, nil, now); err == nil {
		t.Fatal("duplicate suspension")
	}
	next.State, next.Status = pm.ACTIVE, pm.RUNNING
	transition(Resume, nil, next)
	next.State, next.Status = pm.DEPRECATED, pm.PENDINGDELETE
	transition(Deprecate, nil, next)
	store.EXPECT().UpdateJob(ctx, next, job.Version).Return(nil, repo.ErrPreconditionFailed)
	if err := s.Transition(ctx, job.ID, Deprecate, nil, now); err == nil {
		t.Fatal("lost version race")
	}
	job = next
	if err := s.Transition(ctx, job.ID, Resume, nil, now); err == nil {
		t.Fatal("resumed deprecated job")
	}
}

func TestAdmission(t *testing.T) {
	ctx := t.Context()
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	c := &catalog{}
	seconds := 90
	s := Service{Catalog: c, CollectionInterval: func(context.Context) (time.Duration, error) { return time.Duration(seconds) * time.Second, nil }}
	job := pm.MeasurementJobRequest{CollectionInterval: 90, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"}}
	schema := spec.Components.Schemas["MeasurementJobRequest"].Value
	if err := s.ValidateJobPatch(ctx, job, json.RawMessage(`{"extensions":{"x":9007199254740993}}`), schema); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"collectionInterval":null}`, `{"collectionInterval":89}`, `null`, `{"resourceScopeCriteria":{"unknown":true}}`} {
		if err := s.ValidateJobPatch(ctx, job, json.RawMessage(raw), schema); err == nil {
			t.Fatal(raw)
		}
	}
	seconds++
	if err := s.ValidateJob(ctx, job); err == nil || !strings.Contains(err.Error(), "91") {
		t.Fatal(err)
	}
	seconds--
	c.err = pmdictionary.ErrInvalidSelection
	if err := s.ValidateJob(ctx, job); err == nil {
		t.Fatal("invalid selector")
	}
	c.err = errors.New("dependency failure")
	if err := s.ValidateJob(ctx, job); !errors.Is(err, c.err) {
		t.Fatal(err)
	}
	c.err = nil
	sub := pm.PerformanceSubscriptionData{Callback: "https://smo.example.test/", ReportDeliveryMechanism: pm.NOTIFICATION, MeasurementReportingFrequency: pm.PerformanceReportingFrequency{SubscriptionMode: pm.SAMPLE, ReportInterval: new(90)}}
	subSchema := spec.Components.Schemas["PerformanceSubscriptionData"].Value
	if err := s.ValidateSubscriptionPatch(ctx, sub, json.RawMessage(`{"measurementReportingFrequency":{"reportInterval":null}}`), subSchema); err != nil {
		t.Fatal(err)
	}
	if err := s.ValidateSubscriptionPatch(ctx, sub, json.RawMessage(`{"callback":null}`), subSchema); err == nil {
		t.Fatal("removed callback")
	}
	if err := s.ValidateSubscription(ctx, sub, ""); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	s.ValidateCallback = func(context.Context, string) error { return errors.New("unreachable") }
	if err := s.ValidateSubscription(ctx, sub, ""); err == nil {
		t.Fatal("accepted unreachable callback")
	}
	s.ValidateCallback = func(context.Context, string) error { return nil }
	sub.SubscriptionCriteria.MeasurementCriteria = &[]uuid.UUID{uuid.New()}
	c.err = pmdictionary.ErrNotFound
	if err := s.ValidateSubscription(ctx, sub, ""); err == nil {
		t.Fatal("accepted missing measurement")
	}
	c.err = nil
	sub.SubscriptionCriteria.JobCriteria = &[]uuid.UUID{uuid.New()}
	if err := s.ValidateSubscription(ctx, sub, ""); err == nil {
		t.Fatal("accepted missing job")
	}
	c.templates = []models.MeasurementJob{{ID: (*sub.SubscriptionCriteria.JobCriteria)[0]}}
	if err := s.ValidateSubscription(ctx, sub, ""); err != nil {
		t.Fatal(err)
	}
	seconds++
	if err := s.ValidateSubscription(ctx, sub, ""); err == nil {
		t.Fatal("accepted low report interval")
	}
}

type recorder struct {
	reporter.Reporter
	added, removed uuid.UUID
}

func (r *recorder) SyncSubscription(_ context.Context, sub models.PerformanceSubscription) error {
	r.added = sub.ID
	return nil
}
func (r *recorder) RemoveSubscription(_ context.Context, id uuid.UUID) error {
	r.removed = id
	return errors.New("offline")
}

func TestSubscriptions(t *testing.T) {
	ctx := t.Context()
	s := Service{}
	if _, _, err := s.Subscriptions(ctx, Selection{}); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	r := &recorder{}
	s.Reporter = r
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	s.Repository = store
	sub := models.PerformanceSubscription{ID: uuid.New(), EventCursor: 17}
	store.EXPECT().ListSubscriptions(ctx, repo.PageRequest{}).Return(repo.Page[models.PerformanceSubscription]{Items: []models.PerformanceSubscription{sub}}, nil)
	rows, link, err := s.Subscriptions(ctx, Selection{})
	if err != nil || link != nil || len(rows) != 1 || rows[0].PerformanceSubscriptionId != sub.ID {
		t.Fatal(rows, link, err)
	}
	s.Sync(ctx, sub.ID, &sub)
	s.Sync(ctx, sub.ID, nil)
	if r.added != sub.ID || r.removed != sub.ID {
		t.Fatal(r)
	}
}

func TestSelection(t *testing.T) {
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	schema := spec.Components.Schemas["MeasurementJob"].Value
	path := constants.MeasurementJobsPath
	for _, field := range []string{"unknown", "state/id", "extensions,"} {
		if _, err := Select(schema, path, nil, &field, nil, nil, nil, nil); err == nil {
			t.Fatal(field)
		}
	}
	for _, filter := range []string{"(", "(eq,callback,x)"} {
		if _, err := Select(schema, path, nil, nil, nil, nil, &filter, nil); err == nil {
			t.Fatal(filter)
		}
	}
	if _, err := Select(schema, path, new("true"), new("state"), nil, nil, nil, nil); err == nil {
		t.Fatal("conflicting selectors")
	}
	if _, err := Select(schema, path, nil, nil, nil, new("abc"), nil, nil); err == nil {
		t.Fatal("bad flag")
	}
	q, err := Select(schema, path, nil, new("extensions/site/id"), new("extensions/private"), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ext := serviceconfig.Extensions{"site": map[string]any{"id": json.Number("9007199254740993"), "key": true}, "private": "hidden"}
	job := pm.MeasurementJob{Extensions: &ext, MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpu"}}
	out, err := Project(q, job)
	if err != nil || len(*out.Extensions) != 1 || len(out.MeasurementSelectionCriteria) != 1 {
		t.Fatal(out, err)
	}
	site := (*out.Extensions)["site"].(map[string]any)
	if len(site) != 1 || site["id"] != json.Number("9007199254740993") {
		t.Fatal(site)
	}
	filter := "(eq,state,ACTIVE)"
	fields := "performanceMeasurementJobId"
	q, err = Select(schema, path, nil, &fields, nil, nil, &filter, nil)
	if err != nil || q.Needs("measuredResources") || !q.Needs("state") {
		t.Fatal(q, err)
	}
	c := &catalog{}
	for i := 0; i < pageSize+2; i++ {
		id := uuid.UUID{}
		id[15] = byte(i + 1)
		c.templates = append(c.templates, models.MeasurementJob{ID: id, State: pm.ACTIVE})
	}
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	s := Service{Catalog: c, Repository: store}
	stored := c.templates[0]
	stored.State = pm.SUSPENDED
	store.EXPECT().ListJobs(t.Context(), repo.PageRequest{}).Return(repo.Page[models.MeasurementJob]{Items: []models.MeasurementJob{stored}}, nil).Times(2)
	rows, link, err := s.Jobs(t.Context(), q)
	if err != nil || len(rows) != pageSize || link == nil || rows[0].PerformanceMeasurementJobId != c.templates[1].ID {
		t.Fatal(len(rows), link, err)
	}
	u, err := url.Parse(strings.Split((*link)[1:], ">")[0])
	if err != nil {
		t.Fatal(err)
	}
	token := u.Query().Get(marker)
	if _, err := Select(schema, path, nil, nil, nil, nil, nil, &token); err == nil {
		t.Fatal("marker reused across queries")
	}
	q, err = Select(schema, path, nil, &fields, nil, nil, &filter, &token)
	if err != nil {
		t.Fatal(err)
	}
	rows, link, err = s.Jobs(t.Context(), q)
	if err != nil || len(rows) != 1 || link != nil {
		t.Fatal(len(rows), link, err)
	}
}

func TestDependencyFailures(t *testing.T) {
	ctx := t.Context()
	unavailable := errors.New("dependency down")
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	s := Service{Repository: store, Catalog: &catalog{}, Resolver: &scope{}, CollectionInterval: func(context.Context) (time.Duration, error) { return 0, unavailable }}
	if err := s.ValidateJob(ctx, pm.MeasurementJobRequest{CollectionInterval: 90}); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	job := models.MeasurementJob{ID: uuid.New(), State: pm.ACTIVE}
	store.EXPECT().GetJob(ctx, job.ID).Return(nil, unavailable)
	if _, err := s.Job(ctx, job.ID); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	store.EXPECT().GetJob(ctx, job.ID).Return(&job, nil)
	store.EXPECT().UpdateJob(ctx, gomock.Any(), job.Version).Return(nil, unavailable)
	if err := s.Transition(ctx, job.ID, Suspend, nil, time.Now()); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	store.EXPECT().ListCollectedMeasurements(ctx, job.ID).Return(nil, unavailable)
	if _, err := s.Metadata(ctx, job, Selection{}); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	store.EXPECT().ListJobs(ctx, repo.PageRequest{}).Return(repo.Page[models.MeasurementJob]{}, unavailable)
	if _, _, err := s.Jobs(ctx, Selection{}); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
}
