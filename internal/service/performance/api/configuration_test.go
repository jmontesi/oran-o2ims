/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api_test

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/oapi-codegen/nullable"
	"go.uber.org/mock/gomock"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	mockrepo "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
)

func configurationRouter(t *testing.T) (*mockrepo.MockRepository, http.Handler) {
	t.Helper()
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	store := mockrepo.NewMockRepository(gomock.NewController(t))
	server := api.NewPerformanceServer(&api.PerformanceServerConfig{Repository: store})
	mux := http.NewServeMux()
	server.Register(mux, []middleware.Middleware{middleware.OpenAPIValidation(spec)})
	return store, commonserver.WrapHandler(mux, api.CurrentVersion, constants.O2IMSPerformanceBaseURL, constants.O2IMSPerformanceAPIPath)
}

type disconnectedClient struct{ *httptest.ResponseRecorder }

func (disconnectedClient) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestConfigurationProblemWriteFailure(t *testing.T) {
	server := api.NewPerformanceServer(&api.PerformanceServerConfig{})
	header := `W/"3"`
	response, err := server.PatchServiceConfiguration(t.Context(), pm.PatchServiceConfigurationRequestObject{
		Params: pm.PatchServiceConfigurationParams{IfMatch: &header},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = response.VisitPatchServiceConfigurationResponse(disconnectedClient{httptest.NewRecorder()})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write error: %v", err)
	}
}

func configRequest(t *testing.T, router http.Handler, method, body, tag string, status int, ifNoneMatch ...string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, constants.O2IMSPerformanceBaseURL+constants.PerformanceServiceConfigurationPath, strings.NewReader(body))
	switch method {
	case http.MethodPut:
		request.Header.Set("Content-Type", "application/json")
	case http.MethodPatch:
		request.Header.Set("Content-Type", "application/merge-patch+json")
	}
	if tag != "" {
		request.Header.Set("If-Match", tag)
	}
	if len(ifNoneMatch) != 0 {
		request.Header.Set("If-None-Match", ifNoneMatch[0])
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, request)
	if w.Code != status {
		t.Fatalf("%s: got %d, want %d: %s", method, w.Code, status, w.Body)
	}
	if status >= 400 {
		var p struct {
			Status int
			Detail string
		}
		media, _, err := mime.ParseMediaType(w.Header().Get("Content-Type"))
		if err != nil || media != "application/problem+json" || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != status || p.Detail == "" {
			t.Fatalf("invalid problem response: %v %s", w.Header(), w.Body)
		}
	}
	return w
}

func TestConfigurationRoutes(t *testing.T) {
	store, handler := configurationRouter(t)
	current := &models.PerformanceServiceConfiguration{Version: 3, RetentionPeriod: 7}
	store.EXPECT().GetPerformanceServiceConfiguration(gomock.Any()).Return(current, nil)
	read := configRequest(t, handler, http.MethodGet, "", "", 200)
	if etag := read.Header().Get("ETag"); etag != `"3"` || strings.Contains(read.Body.String(), "extensions") {
		t.Fatalf("unexpected GET: ETag %q, %s", etag, read.Body)
	}

	large := json.Number("9007199254740993")
	config := models.PerformanceServiceConfiguration{RetentionPeriod: 12, Extensions: models.Extensions{"id": large}}
	saved := config
	saved.Version = 4
	store.EXPECT().ReplacePerformanceServiceConfiguration(gomock.Any(), config, repo.ConfigurationPreconditions{MatchVersions: []int64{2, 3}}).Return(&saved, nil)
	updated := configRequest(t, handler, http.MethodPut, `{"retentionPeriod":12,"extensions":{"id":9007199254740993}}`, `W/"4", "2", "foreign,tag", "3"`, 200)
	if updated.Header().Get("ETag") != `"4"` || !strings.Contains(updated.Body.String(), `"id":9007199254740993`) {
		t.Fatalf("unexpected PUT: %v %s", updated.Header(), updated.Body)
	}

	ext := map[string]any{"id": large, "nested": map[string]any{"obsolete": nil}}
	patch := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullableWithValue(ext)}
	store.EXPECT().PatchPerformanceServiceConfiguration(gomock.Any(), patch, repo.ConfigurationPreconditions{MatchVersions: []int64{4}}).
		Return(&models.ConfigurationPatchResult{
			Configuration: &saved,
			Changes:       models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullableWithValue(map[string]any(saved.Extensions))},
		}, nil)
	patched := configRequest(t, handler, http.MethodPatch, `{"extensions":{"id":9007199254740993,"nested":{"obsolete":null}}}`, `"4"`, 200)
	if patched.Header().Get("ETag") != `"4"` || !strings.Contains(patched.Body.String(), `"id":9007199254740993`) {
		t.Fatalf("unexpected PATCH: %v %s", patched.Header(), patched.Body)
	}
	store.EXPECT().PatchPerformanceServiceConfiguration(gomock.Any(), models.PerformanceServiceConfigurationPatch{RetentionPeriod: new(9)}, repo.ConfigurationPreconditions{MatchAny: true}).
		Return(&models.ConfigurationPatchResult{Configuration: current, Changes: models.PerformanceServiceConfigurationPatch{RetentionPeriod: new(9)}}, nil)
	configRequest(t, handler, http.MethodPatch, `{"retentionPeriod":9}`, "*", 200)
	clearExtensions := models.PerformanceServiceConfigurationPatch{Extensions: nullable.NewNullNullable[map[string]any]()}
	store.EXPECT().PatchPerformanceServiceConfiguration(gomock.Any(), clearExtensions, repo.ConfigurationPreconditions{}).
		Return(&models.ConfigurationPatchResult{Configuration: current, Changes: clearExtensions}, nil)
	configRequest(t, handler, http.MethodPatch, `{"extensions":null}`, "", 200)
}

func TestConfigurationPreconditionsAndFailures(t *testing.T) {
	store, handler := configurationRouter(t)
	const replacement = `{"retentionPeriod":14}`
	config := models.PerformanceServiceConfiguration{RetentionPeriod: 14}
	for _, header := range []string{`W/"1"`, `"01"`, `"foreign"`, `"9223372036854775808"`} {
		configRequest(t, handler, http.MethodPut, replacement, header, 412)
	}
	for _, header := range []string{`1`, `"1" "2"`, `*, "1"`, `"unterminated`} {
		configRequest(t, handler, http.MethodPatch, "{}", header, 400)
	}
	store.EXPECT().PatchPerformanceServiceConfiguration(gomock.Any(), models.PerformanceServiceConfigurationPatch{}, repo.ConfigurationPreconditions{MatchVersions: []int64{1}}).Return(nil, repo.ErrPreconditionFailed)
	configRequest(t, handler, http.MethodPatch, "{}", `"1"`, 412)
	store.EXPECT().ReplacePerformanceServiceConfiguration(gomock.Any(), config, repo.ConfigurationPreconditions{MatchAny: true}).Return(nil, repo.ErrPreconditionFailed)
	configRequest(t, handler, http.MethodPut, replacement, "*", 412)

	store.EXPECT().ReplacePerformanceServiceConfiguration(gomock.Any(), config, repo.ConfigurationPreconditions{}).Return(nil, repo.ErrInvalidRetentionPeriod)
	configRequest(t, handler, http.MethodPut, replacement, "", 400)
	configRequest(t, handler, http.MethodPut, `{"retentionPeriod":0}`, "", 400)
	configRequest(t, handler, http.MethodPatch, `{"retentionPeriod":null}`, "", 400)

	dbErr := errors.New("sensitive database detail")
	store.EXPECT().GetPerformanceServiceConfiguration(gomock.Any()).Return(nil, dbErr)
	store.EXPECT().ReplacePerformanceServiceConfiguration(gomock.Any(), config, repo.ConfigurationPreconditions{}).Return(nil, dbErr)
	for _, w := range []*httptest.ResponseRecorder{
		configRequest(t, handler, http.MethodGet, "", "", 500),
		configRequest(t, handler, http.MethodPut, replacement, "", 500),
	} {
		if strings.Contains(w.Body.String(), dbErr.Error()) {
			t.Fatal("response exposed a database error")
		}
	}
}

func TestConfigurationIfNoneMatch(t *testing.T) {
	store, handler := configurationRouter(t)
	config := models.PerformanceServiceConfiguration{RetentionPeriod: 14}
	const replacement = `{"retentionPeriod":14}`
	store.EXPECT().ReplacePerformanceServiceConfiguration(gomock.Any(), config, repo.ConfigurationPreconditions{NonMatchAny: true}).
		Return(nil, repo.ErrPreconditionFailed)
	configRequest(t, handler, http.MethodPut, replacement, "", 412, "*")
	store.EXPECT().PatchPerformanceServiceConfiguration(gomock.Any(), models.PerformanceServiceConfigurationPatch{},
		repo.ConfigurationPreconditions{MatchVersions: []int64{3}, NonMatchVersions: []int64{3, 4}}).
		Return(nil, repo.ErrPreconditionFailed)
	configRequest(t, handler, http.MethodPatch, "{}", `"3"`, 412, `W/"3", "4", "foreign,tag"`)
	configRequest(t, handler, http.MethodPut, replacement, "", 400, `*, "4"`)
	store.EXPECT().ReplacePerformanceServiceConfiguration(gomock.Any(), config, repo.ConfigurationPreconditions{}).
		Return(&config, nil)
	configRequest(t, handler, http.MethodPut, replacement, "", 200, `W/"001", "unknown"`)
}
