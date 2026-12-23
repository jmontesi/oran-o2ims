/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package performance

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/client-go/dynamic"
	kubeconfig "sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	ctlrutils "github.com/openshift-kni/oran-o2ims/internal/controllers/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/db"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

// Serve starts the authenticated HTTPS endpoint and any injected reporter.
func Serve(config *api.PerformanceServerConfig) error {
	if err := config.Query.Validate(); err != nil {
		return fmt.Errorf("performance query configuration: %w", err)
	}
	swagger, err := generated.GetSwagger()
	if err != nil {
		return fmt.Errorf("load performance OpenAPI: %w", err)
	}
	if config.CollectionInterval == nil {
		cluster, err := kubeconfig.GetConfig()
		if err != nil {
			return fmt.Errorf("load hub configuration: %w", err)
		}
		hub, err := dynamic.NewForConfig(cluster)
		if err != nil {
			return fmt.Errorf("create MCO client: %w", err)
		}
		config.CollectionInterval = func(ctx context.Context) (time.Duration, error) {
			return serviceconfig.CollectionInterval(ctx, hub, config.Query.MCOName)
		}
	}
	server := api.NewPerformanceServer(config)
	cfg := commonserver.Config{
		ServiceName: constants.PerformanceServerCmd, Swagger: swagger, Version: api.CurrentVersion,
		BaseURL: constants.O2IMSPerformanceBaseURL, APIPath: constants.O2IMSPerformanceAPIPath,
		Common: &config.CommonServerConfig, Register: server.Register,
	}
	if server.ConfigurationRepository == nil {
		var pool *pgxpool.Pool
		cfg.Setup = func(ctx context.Context) error {
			password, ok := os.LookupEnv(ctlrutils.PerformancePasswordEnvName)
			if !ok {
				return fmt.Errorf("missing %s environment variable", ctlrutils.PerformancePasswordEnvName)
			}
			settings := db.GetPgConfig(ctlrutils.InventoryPerformance, password, ctlrutils.InventoryPerformance)
			connected, err := db.NewPgxPool(ctx, settings)
			if err != nil {
				return fmt.Errorf("connect to performance database: %w", err)
			}
			pool = connected
			server.ConfigurationRepository = &repo.PerformanceRepository{Db: pool}
			return nil
		}
		cfg.Teardown = func() {
			if pool != nil {
				pool.Close()
			}
		}
	}
	if config.Reporter != nil {
		cfg.Background = config.Reporter.Start
	}
	if err := commonserver.Serve(cfg); err != nil {
		return fmt.Errorf("performance server: %w", err)
	}
	return nil
}
