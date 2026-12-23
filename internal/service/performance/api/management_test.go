/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"k8s.io/apiserver/pkg/authentication/authenticator"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/auth"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	mockrepo "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

type testCatalog struct {
	pmdictionary.Catalog
	jobs []models.MeasurementJob
}

func (c testCatalog) TierZeroJobs(context.Context) ([]models.MeasurementJob, error) {
	return c.jobs, nil
}
func (c testCatalog) Select(_ context.Context, criteria pm.MeasurementSelectionCriteria) ([]pmdictionary.Entry, error) {
	if criteria["measurementName"] != "cpuUtilization" {
		return nil, pmdictionary.ErrInvalidSelection
	}
	return []pmdictionary.Entry{{}}, nil
}

type testScope struct{ err error }

func (r testScope) Resolve(context.Context, *pm.ResourceScopeCriteria, pmdictionary.Entry) ([]resolver.Target, error) {
	return nil, r.err
}

const jobBody = `{"collectionInterval":90,"measurementSelectionCriteria":{"measurementName":"cpuUtilization"}}`
const subBody = `{"callback":"https://smo.example.test/events","subscriptionCriteria":{},"reportDeliveryMechanism":"NOTIFICATION","measurementReportingFrequency":{"subscriptionMode":"SAMPLE","reportInterval":90}}`
const jobs = constants.MeasurementJobsPath
const subs = constants.PerformanceSubscriptionsPath

func newRouter(t *testing.T, c *api.PerformanceServerConfig, extra ...middleware.Middleware) http.Handler {
	t.Helper()
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := middleware.NewFilterAdapterFromSwagger(slog.Default(), spec)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.NewPerformanceServer(c).Register(mux, append([]middleware.Middleware{middleware.OpenAPIValidation(spec), middleware.ResponseFilter(adapter)}, extra...))
	return commonserver.WrapHandler(mux, api.CurrentVersion, constants.O2IMSPerformanceBaseURL, constants.O2IMSPerformanceAPIPath)
}

func config(store repo.ManagementRepository) *api.PerformanceServerConfig {
	return &api.PerformanceServerConfig{Repository: store, Catalog: testCatalog{}, Resolver: testScope{},
		CollectionInterval: func(context.Context) (time.Duration, error) { return 90 * time.Second, nil },
		ValidateCallback: func(_ context.Context, callback string) error {
			if callback != "https://smo.example.test/events" {
				return errors.New("rejected")
			}
			return nil
		}}
}

func call(t *testing.T, h http.Handler, method, path, body, tag string, status int) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, constants.O2IMSPerformanceBaseURL+path, strings.NewReader(body))
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	if method == "PATCH" {
		r.Header.Set("Content-Type", "application/merge-patch+json")
	}
	if tag != "" {
		r.Header.Set("If-Match", tag)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != status || w.Header().Get("Version") != api.CurrentVersion {
		t.Fatalf("%s %s got %d want %d: %s", method, path, w.Code, status, w.Body)
	}
	if status >= 400 {
		var p struct {
			Status int
			Detail string
		}
		if !strings.HasPrefix(w.Header().Get("Content-Type"), "application/problem+json") || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != status || p.Detail == "" {
			t.Fatalf("invalid error %v %s", w.Header(), w.Body)
		}
	}
	if (status == 202 || status == 204) && w.Body.Len() != 0 {
		t.Fatalf("unexpected body %s", w.Body)
	}
	return w
}

func jobFixture() models.MeasurementJob {
	return models.MeasurementJob{ID: uuid.New(), Version: 1, Definition: pm.MeasurementJobRequest{MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{"measurementName": "cpuUtilization"}, CollectionInterval: 90}, State: pm.ACTIVE, Status: pm.RUNNING}
}

func samePatch(raw string) gomock.Matcher {
	return gomock.Cond(func(got json.RawMessage) bool {
		var a, b serviceconfig.Extensions
		return json.Unmarshal(got, &a) == nil && json.Unmarshal([]byte(raw), &b) == nil && reflect.DeepEqual(a, b)
	})
}

func TestJobHTTP(t *testing.T) {
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	// Expose only the operations used by the management API.
	h := newRouter(t, config(struct{ repo.ManagementRepository }{store}))
	job := jobFixture()
	path := jobs + "/" + job.ID.String()
	anyArg := gomock.Any()
	small := strings.Replace(jobBody, "90", "89", 1)
	if w := call(t, h, "POST", jobs, small, "", 400); !strings.Contains(w.Body.String(), "90") {
		t.Fatal(w.Body)
	}
	store.EXPECT().CreateJob(anyArg, anyArg).DoAndReturn(func(_ context.Context, created models.MeasurementJob) (*models.MeasurementJob, error) {
		if created.ID == uuid.Nil || created.Preinstalled || created.State != pm.ACTIVE || created.Definition.CollectionInterval != 90 {
			t.Fatal(created)
		}
		return &job, nil
	})
	w := call(t, h, "POST", jobs, jobBody, "", 201)
	if w.Header().Get("Location") != constants.O2IMSPerformanceBaseURL+path || w.Header().Get("ETag") != `"1"` {
		t.Fatal(w.Header())
	}
	store.EXPECT().CreateJob(anyArg, anyArg).Return(nil, errors.New("storage error"))
	call(t, h, "POST", jobs, jobBody, "", 500)
	call(t, h, "GET", path+"?fields=unknown", "", "", 400)
	store.EXPECT().GetJob(anyArg, job.ID).Return(nil, utils.ErrNotFound)
	call(t, h, "GET", path, "", "", 404)
	store.EXPECT().GetJob(anyArg, job.ID).Return(&job, nil).AnyTimes()
	store.EXPECT().ListCollectedMeasurements(anyArg, job.ID).Return([]models.CollectedMeasurement{{JobID: job.ID}}, nil)
	w = call(t, h, "GET", path, "", "", 200)
	if !strings.Contains(w.Body.String(), "collectedMeasurements") || w.Header().Get("ETag") != `"1"` {
		t.Fatal(w.Body)
	}
	store.EXPECT().ListCollectedMeasurements(anyArg, job.ID).Return(nil, errors.New("history unavailable"))
	call(t, h, "GET", path, "", "", 500)
	call(t, h, "PATCH", path, "{}", `"2"`, 412)
	call(t, h, "PATCH", path, "{}", "invalid", 400)
	call(t, h, "PATCH", path, `{"collectionInterval":89}`, "", 400)
	call(t, h, "PATCH", path, `{"state":"ACTIVE"}`, "", 400)
	const raw = `{"collectionInterval":91,"extensions":{"site":null}}`
	next := job
	next.Version++
	next.Definition.CollectionInterval = 91
	store.EXPECT().PatchJob(anyArg, job.ID, samePatch(raw), job.Version).Return(&next, nil)
	w = call(t, h, "PATCH", path, raw, `"1"`, 200)
	if w.Header().Get("ETag") != `"2"` {
		t.Fatal(w.Header())
	}
	store.EXPECT().PatchJob(anyArg, job.ID, json.RawMessage("{}"), job.Version).Return(nil, repo.ErrPreconditionFailed)
	call(t, h, "PATCH", path, "{}", "", 409)
	call(t, h, "DELETE", path, "", "", 409)
	call(t, h, "POST", path+"/resume", "", "", 409)
	call(t, h, "POST", path+"/suspend", `{"endTime":"2000-01-01T00:00:00Z"}`, "", 400)
	suspended := job
	suspended.State, suspended.Status = pm.SUSPENDED, pm.IDLE
	store.EXPECT().UpdateJob(anyArg, suspended, job.Version).Return(&suspended, nil)
	call(t, h, "POST", path+"/suspend", "", "", 202)
	active := job
	job = suspended
	store.EXPECT().UpdateJob(anyArg, active, job.Version).Return(&active, nil)
	call(t, h, "POST", path+"/resume", "", "", 202)
	deleted := job
	deleted.State, deleted.Status = pm.DEPRECATED, pm.PENDINGDELETE
	store.EXPECT().UpdateJob(anyArg, deleted, job.Version).Return(&deleted, nil)
	call(t, h, "DELETE", path, "", "", 204)
	job = deleted
	call(t, h, "PATCH", path, "{}", "", 409)
	job.Definition.Extensions = &serviceconfig.Extensions{"bad": make(chan int)}
	call(t, h, "GET", path+"?fields=extensions", "", "", 500)
}

func TestCatalogOnlyHTTP(t *testing.T) {
	c := config(nil)
	job := jobFixture()
	job.Version, job.Preinstalled = 0, true
	path := jobs + "/" + job.ID.String()
	c.Catalog = testCatalog{jobs: []models.MeasurementJob{job}}
	h := newRouter(t, c)
	call(t, h, "GET", path, "", "", 200)
	call(t, h, "PATCH", path, "{}", "", 403)
	call(t, h, "DELETE", path, "", "", 403)
	call(t, h, "POST", path+"/suspend", "", "", 403)
	call(t, h, "POST", path+"/resume", "", "", 403)
	call(t, h, "POST", jobs, jobBody, "", 503)
	call(t, h, "GET", subs, "", "", 503)
	call(t, h, "POST", subs, subBody, "", 503)
	path = subs + "/" + job.ID.String()
	call(t, h, "GET", path, "", "", 503)
	call(t, h, "PATCH", path, "{}", "", 503)
	call(t, h, "DELETE", path, "", "", 503)
}

func TestSubscriptionHTTP(t *testing.T) {
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	h := newRouter(t, config(store))
	anyArg := gomock.Any()
	sub := models.PerformanceSubscription{ID: uuid.New(), Version: 1, EventCursor: 42}
	if err := json.Unmarshal([]byte(subBody), &sub.Definition); err != nil {
		t.Fatal(err)
	}
	path := subs + "/" + sub.ID.String()
	call(t, h, "POST", subs, strings.Replace(subBody, "90", "89", 1), "", 400)
	store.EXPECT().CreateSubscription(anyArg, anyArg).Return(&sub, nil)
	w := call(t, h, "POST", subs, subBody, "", 201)
	if w.Header().Get("Location") != constants.O2IMSPerformanceBaseURL+path || strings.Contains(w.Body.String(), "eventCursor") {
		t.Fatal(w.Header(), w.Body)
	}
	store.EXPECT().CreateSubscription(anyArg, anyArg).Return(nil, errors.New("database down"))
	call(t, h, "POST", subs, subBody, "", 500)
	call(t, h, "GET", path+"?fields=unknown", "", "", 400)
	store.EXPECT().GetSubscription(anyArg, sub.ID).Return(nil, utils.ErrNotFound).Times(2)
	call(t, h, "GET", path, "", "", 404)
	call(t, h, "PATCH", path, "{}", "", 404)
	store.EXPECT().GetSubscription(anyArg, sub.ID).Return(&sub, nil).AnyTimes()
	call(t, h, "GET", path, "", "", 200)
	call(t, h, "PATCH", path, "{}", `"2"`, 412)
	call(t, h, "PATCH", path, `{"callback":"https://other.example.test/"}`, "", 400)
	call(t, h, "PATCH", path, `{"measurementReportingFrequency":{"subscriptionMode":null}}`, "", 400)
	const raw = `{"measurementReportingFrequency":{"reportInterval":120},"consumerPerformanceSubscriptionId":null}`
	next := sub
	next.Version++
	next.Definition.MeasurementReportingFrequency.ReportInterval = new(120)
	store.EXPECT().PatchSubscription(anyArg, sub.ID, samePatch(raw), sub.Version).Return(&next, nil)
	w = call(t, h, "PATCH", path, raw, `"1"`, 200)
	if w.Header().Get("ETag") != `"2"` || !strings.Contains(w.Body.String(), "120") {
		t.Fatal(w.Body)
	}
	store.EXPECT().PatchSubscription(anyArg, sub.ID, json.RawMessage("{}"), sub.Version).Return(nil, repo.ErrPreconditionFailed)
	call(t, h, "PATCH", path, "{}", `"1"`, 412)
	sub.Definition.Extensions = &serviceconfig.Extensions{"bad": make(chan int)}
	call(t, h, "GET", path, "", "", 500)
	store.EXPECT().DeleteSubscription(anyArg, sub.ID).Return(nil)
	call(t, h, "DELETE", path, "", "", 204)
	store.EXPECT().DeleteSubscription(anyArg, sub.ID).Return(utils.ErrNotFound)
	call(t, h, "DELETE", path, "", "", 404)
}

func TestManagementLists(t *testing.T) {
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	h := newRouter(t, config(store))
	call(t, h, "GET", jobs+"?filter=(eq,callback,x)", "", "", 400)
	call(t, h, "GET", subs+"?nextpage_opaque_marker=invalid", "", "", 400)
	store.EXPECT().ListJobs(gomock.Any(), repo.PageRequest{}).Return(repo.Page[models.MeasurementJob]{}, errors.New("offline"))
	call(t, h, "GET", jobs, "", "", 500)
	var jobRows []models.MeasurementJob
	var subRows []models.PerformanceSubscription
	for i := 0; i < 103; i++ {
		id := uuid.MustParse(fmt.Sprintf("00000000-0000-4000-8000-%012d", i))
		name := "keep"
		if i == 0 || i == 2 {
			name = "skip"
		}
		job := jobFixture()
		job.Definition.ConsumerPerformanceJobId = &name
		job.ID = id
		jobRows = append(jobRows, job)
		subRows = append(subRows, models.PerformanceSubscription{ID: id, Definition: pm.PerformanceSubscriptionData{ConsumerPerformanceSubscriptionId: &name}})
	}
	store.EXPECT().ListJobs(gomock.Any(), repo.PageRequest{}).Return(repo.Page[models.MeasurementJob]{Items: jobRows[:3], Next: "more"}, nil).Times(2)
	store.EXPECT().ListJobs(gomock.Any(), repo.PageRequest{Next: "more"}).Return(repo.Page[models.MeasurementJob]{Items: jobRows[3:]}, nil).Times(2)
	store.EXPECT().ListSubscriptions(gomock.Any(), repo.PageRequest{}).Return(repo.Page[models.PerformanceSubscription]{Items: subRows}, nil).Times(2)
	for _, tc := range []struct{ path, field, id string }{{jobs, "consumerPerformanceJobId", "performanceMeasurementJobId"}, {subs, "consumerPerformanceSubscriptionId", "performanceSubscriptionId"}} {
		path := tc.path + "?filter=(eq," + tc.field + ",keep);(neq," + tc.field + ",skip)&fields=" + tc.id
		seen := map[string]bool{}
		for _, size := range []int{100, 1} {
			w := call(t, h, "GET", path, "", "", 200)
			var rows []map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &rows); err != nil || len(rows) != size {
				t.Fatalf("%v got %d", err, len(rows))
			}
			for _, row := range rows {
				id := row[tc.id].(string)
				if row[tc.field] != nil || seen[id] {
					t.Fatal(row)
				}
				seen[id] = true
			}
			link := w.Header().Get("Link")
			if size == 1 && link != "" {
				t.Fatal(link)
			}
			if size == 100 {
				if !strings.Contains(link, `rel="next"`) || !strings.Contains(link, "filter=") {
					t.Fatal(link)
				}
				path = strings.TrimPrefix(strings.Split(link, ">")[0], "<"+constants.O2IMSPerformanceBaseURL)
			}
		}
	}
}

func TestManagementAuthorization(t *testing.T) {
	c := config(nil)
	authenticate := authenticator.RequestFunc(func(r *http.Request) (*authenticator.Response, bool, error) {
		return &authenticator.Response{User: &user.DefaultInfo{Name: "reader"}}, r.Method != http.MethodGet, nil
	})
	deny := authorizer.AuthorizerFunc(func(context.Context, authorizer.Attributes) (authorizer.Decision, string, error) {
		return authorizer.DecisionDeny, "", nil
	})
	h := newRouter(t, c, auth.Authorizer(deny), auth.Authenticator(nil, authenticate))
	call(t, h, "GET", jobs, "", "", 401)
	call(t, h, "POST", jobs, jobBody, "", 403)
	call(t, h, "PUT", jobs, "", "", 405)
}
