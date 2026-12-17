/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api_test

import (
	"encoding/json"
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/openshift-kni/oran-o2ims/internal/constants"
	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	mockrepo "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo/generated"
	"go.uber.org/mock/gomock"
)

func TestPerformanceRoutes(t *testing.T) {
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	if err := spec.Validate(t.Context(), openapi3.EnableSchemaFormatValidation(), openapi3.EnableExamplesValidation()); err != nil {
		t.Fatal(err)
	}
	if spec.Paths.Find(constants.O2IMSPerformanceBaseURL+"/performanceDictionaries") != nil || spec.Paths.Find(constants.O2IMSPerformanceBaseURL+"/performanceDictionaries/{id}") != nil {
		t.Fatal("performance dictionary discovery belongs to the inventory and cluster APIs")
	}
	server := api.NewPerformanceServer(&api.PerformanceServerConfig{Repository: mockrepo.NewMockRepository(gomock.NewController(t))})
	mux := http.NewServeMux()
	server.Register(mux, []middleware.Middleware{middleware.OpenAPIValidation(spec)})
	router := commonserver.WrapHandler(mux, api.CurrentVersion, constants.O2IMSPerformanceBaseURL, constants.O2IMSPerformanceAPIPath)

	health := httptest.NewRecorder()
	router.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("health status %d", health.Code)
	}
	const id = "/5f0e60cb-b20f-4193-8fa4-da1c7c54b33a"
	const sub = `{"reportDeliveryMechanism":"NOTIFICATION","subscriptionCriteria":{},"measurementReportingFrequency":{"subscriptionMode":"SAMPLE"},"callback":"https://smo.example.test/reports"}`
	const stream = `{"reportDeliveryMechanism":"STREAM","subscriptionCriteria":{},"measurementReportingFrequency":{"subscriptionMode":"SAMPLE"}}`
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/api_versions", "", 200},
		{"GET", "/v2/api_versions", "", 200},
		{"GET", "/v2/measurementJobs?filter=(eq,state,ACTIVE)&nextpage_opaque_marker=p2", "", 501},
		{"POST", constants.APIVersionV2 + constants.MeasurementJobsPath, `{"collectionInterval":300,"measurementSelectionCriteria":{"measurementName":"memoryUsed"}}`, 501},
		{"GET", constants.APIVersionV2 + constants.MeasurementJobsPath + id, "", 501},
		{"PATCH", constants.APIVersionV2 + constants.MeasurementJobsPath + id, `{"collectionInterval":600}`, 501},
		{"DELETE", constants.APIVersionV2 + constants.MeasurementJobsPath + id, "", 501},
		{"POST", constants.APIVersionV2 + constants.MeasurementJobsPath + id + "/suspend", "", 501},
		{"POST", constants.APIVersionV2 + constants.MeasurementJobsPath + id + "/resume", "", 501},
		{"GET", constants.APIVersionV2 + constants.PerformanceServiceConfigurationPath, "", 501},
		{"PUT", constants.APIVersionV2 + constants.PerformanceServiceConfigurationPath, `{"retentionPeriod":7}`, 501},
		{"PATCH", constants.APIVersionV2 + constants.PerformanceServiceConfigurationPath, `{"extensions":null}`, 501},
		{"GET", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath, "", 501},
		{"POST", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath, sub, 501},
		{"POST", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath, stream, 400},
		{"POST", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath, strings.Replace(sub, "NOTIFICATION", "FILE", 1), 400},
		{"PATCH", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath + id, `{"reportDeliveryMechanism":"FILE"}`, 400},
		{"PATCH", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath + id, `{"reportDeliveryMechanism":"STREAM"}`, 400},
		{"POST", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath, strings.Replace(sub, "NOTIFICATION", "STREAM", 1), 400},
		{"POST", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath, strings.Replace(stream, "STREAM", "NOTIFICATION", 1), 400},
		{"GET", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath + id, "", 501},
		{"PATCH", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath + id, `{}`, 501},
		{"DELETE", constants.APIVersionV2 + constants.PerformanceSubscriptionsPath + id, "", 501},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, constants.O2IMSPerformanceAPIPath+tc.path, strings.NewReader(tc.body))
			if tc.method == "PATCH" {
				r.Header.Set("Content-Type", "application/merge-patch+json")
				r.Header.Set("If-Match", `"1"`)
			} else if tc.body != "" {
				r.Header.Set("Content-Type", "application/json")
			}
			w := httptest.NewRecorder()
			router.ServeHTTP(w, r)
			if w.Code != tc.want || w.Header().Get("Version") != "2.3.0" {
				t.Fatalf("status %d, headers %v, body %s", w.Code, w.Header(), w.Body)
			}
			if tc.want == http.StatusOK {
				var versions common.APIVersions
				if err := json.Unmarshal(w.Body.Bytes(), &versions); err != nil {
					t.Fatal(err)
				}
				if versions.UriPrefix == nil || *versions.UriPrefix != constants.O2IMSPerformanceBaseURL+"/" || versions.ApiVersions == nil || len(*versions.ApiVersions) != 1 || (*versions.ApiVersions)[0].Version == nil || *(*versions.ApiVersions)[0].Version != api.CurrentVersion {
					t.Fatalf("invalid discovery: %s", w.Body)
				}
				return
			}
			media, _, err := mime.ParseMediaType(w.Header().Get("Content-Type"))
			if err != nil || media != "application/problem+json" {
				t.Fatalf("invalid problem media type: %s", media)
			}
			var problem common.ProblemDetails
			if err := json.Unmarshal(w.Body.Bytes(), &problem); err != nil {
				t.Fatal(err)
			}
			if problem.Status != tc.want || problem.Detail == "" {
				t.Fatalf("invalid problem: %s", w.Body)
			}
		})
	}
}

func TestMeasurementValueContract(t *testing.T) {
	spec, err := pm.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	schema := spec.Components.Schemas["MeasurementValue"].Value
	for _, tc := range []struct {
		payload string
		valid   bool
	}{
		{`{"performanceMeasureName":"diskIO","measurementCollectionTime":"2026-12-15T10:00:00Z","value":0,"isSuspect":false,"extensions":{"measurementDimensions":{"device":"vda"}}}`, true},
		{`{"isSuspect":true,"extensions":{"dataStatus":"DATA_UNAVAILABLE","unavailableScope":"RESOURCE"}}`, true},
		{`{"isSuspect":true,"extensions":{"dataStatus":"DATA_UNAVAILABLE","unavailableScope":"MEASURE"}}`, false},
		{`{"performanceMeasureName":"diskIO","value":1,"isSuspect":false}`, false},
	} {
		var wire any
		if err := json.Unmarshal([]byte(tc.payload), &wire); err != nil {
			t.Fatal(err)
		}
		if err := schema.VisitJSON(wire); (err == nil) != tc.valid {
			t.Errorf("validation of %s: %v", tc.payload, err)
		}
		if tc.valid {
			var sample pm.MeasurementValue
			if err := json.Unmarshal([]byte(tc.payload), &sample); err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(sample)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(encoded, &wire); err != nil {
				t.Fatal(err)
			}
			if err := schema.VisitJSON(wire); err != nil {
				t.Fatalf("invalid round trip %s: %v", encoded, err)
			}
		}
	}
}
