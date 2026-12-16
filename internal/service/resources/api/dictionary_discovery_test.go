/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/openshift-kni/oran-o2ims/internal/service/resources/api/generated"
)

func TestPerformanceDictionaryDiscovery(t *testing.T) {
	router := generated.Handler(generated.NewStrictHandler(&ResourceServer{}, nil))
	for _, path := range []string{"resourceTypes/ID/performanceDictionary", "performanceDictionaries/ID"} {
		path = "/O2ims_infrastructureInventory/v2/" + strings.ReplaceAll(path, "ID", "5f0e60cb-b20f-4193-8fa4-da1c7c54b33a")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusNotImplemented || w.Header().Get("Content-Type") != "application/problem+json" {
			t.Errorf("GET %s: %d %v", path, w.Code, w.Header())
		}
	}
}
