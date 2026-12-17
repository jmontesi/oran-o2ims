/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package serviceconfig

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

func TestExtensionsUnmarshalJSON(t *testing.T) {
	g := NewWithT(t)
	var extensions Extensions
	err := json.Unmarshal([]byte(`{"id":9007199254740993}`), &extensions)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(extensions["id"]).To(Equal(json.Number("9007199254740993")))

	err = json.Unmarshal([]byte(`[]`), &extensions)
	g.Expect(err).To(HaveOccurred())
}

func TestCollectionInterval(t *testing.T) {
	for _, tc := range []struct {
		name   string
		spec   string
		status int
		want   time.Duration
	}{
		{"default", "{}", 200, 5 * time.Minute},
		{"custom", `{"observabilityAddonSpec":{"interval":90}}`, 200, 90 * time.Second},
		{"zero", `{"observabilityAddonSpec":{"interval":0}}`, 200, 0},
		{"wrong type", `{"observabilityAddonSpec":{"interval":"90"}}`, 200, 0},
		{"unavailable", "{}", 404, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/apis/observability.open-cluster-management.io/v1beta2/multiclusterobservabilities/observability" || r.URL.Query().Has("watch") {
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				if _, err := io.WriteString(w, `{"kind":"MultiClusterObservability","apiVersion":"observability.open-cluster-management.io/v1beta2","spec":`+tc.spec+`}`); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			hub, err := dynamic.NewForConfig(&rest.Config{Host: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			got, err := CollectionInterval(t.Context(), hub, "observability")
			if got != tc.want || (err != nil) != (tc.want == 0) {
				t.Fatalf("interval %v, error %v", got, err)
			}
		})
	}
}
