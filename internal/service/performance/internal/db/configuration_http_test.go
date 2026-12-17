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
	request := func(method, body, etag string, status int) *httptest.ResponseRecorder {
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
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s: got %d, want %d: %s", method, w.Code, status, w.Body)
		}
		return w
	}

	original := request(http.MethodGet, "", "", 200).Header().Get("ETag")
	first := request(http.MethodPut, `{"retentionPeriod":14,"extensions":{"site":{"id":9007199254740993,"old":true}}}`, original, 200).Header().Get("ETag")
	second := request(http.MethodPatch, `{"extensions":{"site":{"old":null,"zone":"east"}}}`, first, 200).Header().Get("ETag")
	if original == "" || first == "" || second == "" || original == first || first == second {
		t.Fatalf("expected changing ETags, got %q, %q, %q", original, first, second)
	}
	request(http.MethodPatch, `{"retentionPeriod":1}`, first, 412)
	request(http.MethodPut, `{"retentionPeriod":2}`, first, 412)
	if tag := request(http.MethodPatch, "{}", second, 200).Header().Get("ETag"); tag != second {
		t.Fatalf("empty patch changed ETag to %q", tag)
	}

	read := request(http.MethodGet, "", "", 200)
	var config pm.PerformanceServiceConfiguration
	if err := json.Unmarshal(read.Body.Bytes(), &config); err != nil {
		t.Fatal(err)
	}
	if read.Header().Get("ETag") != second || config.RetentionPeriod != 14 || config.Extensions == nil {
		t.Fatalf("unexpected configuration after stale writes: %v %s", read.Header(), read.Body)
	}
	site, ok := (*config.Extensions)["site"].(map[string]any)
	if !ok || len(site) != 2 || site["id"] != json.Number("9007199254740993") || site["zone"] != "east" {
		t.Fatalf("merged extensions: %v", config.Extensions)
	}
	request(http.MethodPatch, `{"extensions":null}`, second, 200)
	last := request(http.MethodGet, "", "", 200)
	if strings.Contains(last.Body.String(), "extensions") {
		t.Fatalf("cleared extensions still present: %s", last.Body)
	}
	request(http.MethodPatch, `{"extensions":{"temporary":true}}`, "", 200)
	request(http.MethodPut, `{"retentionPeriod":7}`, "", 200)
	replaced := request(http.MethodGet, "", "", 200)
	if strings.Contains(replaced.Body.String(), "extensions") {
		t.Fatalf("replacement retained old extensions: %s", replaced.Body)
	}
}
