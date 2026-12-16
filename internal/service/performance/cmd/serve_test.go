/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"testing"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

func TestQueryConfig(t *testing.T) {
	cfg := api.PerformanceServerConfig{}
	cmd := newServeCommand(&cfg)
	if cfg.Query.ThanosQuerierURL != serviceconfig.DefaultQuerierURL || cfg.Query.CollectionIntervalFloor != 5*time.Minute {
		t.Fatal("unexpected defaults")
	}
	t.Setenv("PERFORMANCE_THANOS_QUERIER_URL", "https://querier.test:9091")
	t.Setenv("PERFORMANCE_COLLECTION_INTERVAL_FLOOR", "bad-duration")
	if err := cmd.PreRunE(cmd, nil); err == nil {
		t.Fatal("invalid duration accepted")
	}
	if err := cmd.ParseFlags([]string{"--collection-interval-floor=90s"}); err != nil {
		t.Fatal(err)
	}
	if err := cmd.PreRunE(cmd, nil); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Query.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Query.ThanosQuerierURL != "https://querier.test:9091" || cfg.Query.CollectionIntervalFloor != 90*time.Second {
		t.Fatalf("wrong config: %+v", cfg.Query)
	}
	cfg.Query.ThanosQuerierURL = "relative/path"
	if err := cfg.Query.Validate(); err == nil {
		t.Fatal("accepted relative URL")
	}
	cfg.Query.ThanosQuerierURL = serviceconfig.DefaultQuerierURL
	cfg.Query.CollectionIntervalFloor = 0
	if err := cfg.Query.Validate(); err == nil {
		t.Fatal("accepted zero interval")
	}
}
