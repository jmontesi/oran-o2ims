/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

// Exercise the strict routes against the same migrated database the service uses.
func testConfigurationHTTP(t *testing.T, repository repo.PerformanceServiceConfigurationRepository) {
	t.Helper()
	server := api.NewPerformanceServer(&api.PerformanceServerConfig{})
	server.ConfigurationRepository = repository
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	server.Register(mux, []middleware.Middleware{middleware.OpenAPIValidation(spec)})
	request := func(method, body, etag string, status int, ifNoneMatch ...string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, constants.O2IMSPerformanceBaseURL+constants.PerformanceServiceConfigurationPath, strings.NewReader(body))
		switch method {
		case http.MethodPut:
			r.Header.Set("Content-Type", "application/json")
		case http.MethodPatch:
			r.Header.Set("Content-Type", "application/merge-patch+json")
		}
		if etag != "" {
			r.Header.Set("If-Match", etag)
		}
		if len(ifNoneMatch) != 0 {
			r.Header.Set("If-None-Match", ifNoneMatch[0])
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s: got %d, want %d: %s", method, w.Code, status, w.Body)
		}
		return w
	}

	original := request(http.MethodGet, "", "", 200).Header().Get("ETag")
	first := request(http.MethodPut, `{"retentionPeriod":14,"extensions":{"site":{"id":9007199254740993,"old":true}}}`, original, 200).Header().Get("ETag")
	patch := request(http.MethodPatch, `{"extensions":{"site":{"old":null,"zone":"east"}}}`, first, 200, `W/"999999999"`)
	second := patch.Header().Get("ETag")
	if !strings.Contains(patch.Body.String(), `"id":9007199254740993`) || strings.Contains(patch.Body.String(), "retentionPeriod") {
		t.Fatalf("PATCH should return only the resulting extensions: %s", patch.Body)
	}
	if original == "" || first == "" || second == "" || original == first || first == second {
		t.Fatalf("expected changing ETags, got %q, %q, %q", original, first, second)
	}
	request(http.MethodPatch, `{"retentionPeriod":1}`, first, 412)
	request(http.MethodPut, `{"retentionPeriod":2}`, first, 412)
	for _, method := range []string{http.MethodPut, http.MethodPatch} {
		request(method, `{"retentionPeriod":1}`, "", 412, "*")
		request(method, `{"retentionPeriod":1}`, second, 412, "W/"+second+`, "999999999"`)
	}
	request(http.MethodPatch, "{}", "", 412, second)
	for _, body := range []string{"{}", `{"retentionPeriod":14,"extensions":{"site":{"zone":"east"}}}`} {
		noOp := request(http.MethodPatch, body, second, 200)
		if noOp.Header().Get("ETag") != second || strings.TrimSpace(noOp.Body.String()) != "{}" {
			t.Fatalf("PATCH no-op returned %q and changed ETag to %q", noOp.Body, noOp.Header().Get("ETag"))
		}
	}

	assertMergedConfiguration(t, request(http.MethodGet, "", "", 200), second)

	changed := request(http.MethodPatch, `{"retentionPeriod":12}`, second, 200)
	if strings.TrimSpace(changed.Body.String()) != `{"retentionPeriod":12}` || changed.Header().Get("ETag") == second {
		t.Fatalf("PATCH should return only the changed retention period and a new ETag: %s", changed.Body)
	}
	cleared := request(http.MethodPatch, `{"extensions":null}`, changed.Header().Get("ETag"), 200)
	if strings.TrimSpace(cleared.Body.String()) != `{"extensions":null}` {
		t.Fatalf("PATCH should describe the removal: %s", cleared.Body)
	}
	last := request(http.MethodGet, "", "", 200)
	if strings.Contains(last.Body.String(), "extensions") {
		t.Fatalf("cleared extensions still present: %s", last.Body)
	}
	request(http.MethodPatch, `{"extensions":{"temporary":true}}`, "", 200)
	request(http.MethodPut, `{"retentionPeriod":7}`, "", 200, `"999999999"`)
	replaced := request(http.MethodGet, "", "", 200)
	if strings.Contains(replaced.Body.String(), "extensions") {
		t.Fatalf("replacement retained old extensions: %s", replaced.Body)
	}
}

func assertMergedConfiguration(t *testing.T, read *httptest.ResponseRecorder, tag string) {
	t.Helper()

	var config pm.PerformanceServiceConfiguration
	if err := json.Unmarshal(read.Body.Bytes(), &config); err != nil {
		t.Fatal(err)
	}
	if read.Header().Get("ETag") != tag || config.RetentionPeriod != 14 || config.Extensions == nil {
		t.Fatalf("unexpected configuration after stale writes: %v %s", read.Header(), read.Body)
	}
	site, ok := (*config.Extensions)["site"].(map[string]any)
	if !ok || len(site) != 2 || site["id"] != json.Number("9007199254740993") || site["zone"] != "east" {
		t.Fatalf("merged extensions: %v", config.Extensions)
	}
}
