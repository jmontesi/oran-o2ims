/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"testing"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

func TestQueryConfig(t *testing.T) {
	cfg := api.PerformanceServerConfig{}
	cmd := newServeCommand(&cfg)
	if cfg.Query.ThanosQuerierURL != serviceconfig.DefaultQuerierURL {
		t.Fatal("unexpected defaults")
	}
	t.Setenv("PERFORMANCE_THANOS_QUERIER_URL", "https://querier.test:9091")
	cmd.PreRun(cmd, nil)
	if cfg.Query.ThanosQuerierURL != "https://querier.test:9091" {
		t.Fatal(cfg.Query)
	}
	if err := cmd.ParseFlags([]string{"--thanos-querier-url=https://override.test"}); err != nil {
		t.Fatal(err)
	}
	cmd.PreRun(cmd, nil)
	if cfg.Query.ThanosQuerierURL != "https://override.test" {
		t.Fatal(cfg.Query)
	}
	if err := cfg.Query.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Query.ThanosQuerierURL = "relative/path"
	if err := cfg.Query.Validate(); err == nil {
		t.Fatal("accepted relative URL")
	}
}
