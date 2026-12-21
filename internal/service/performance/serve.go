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
	"k8s.io/client-go/kubernetes"
	kubeconfig "sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	ctlrutils "github.com/openshift-kni/oran-o2ims/internal/controllers/utils"
	commonapi "github.com/openshift-kni/oran-o2ims/internal/service/common/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/clients/clusterserver"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/clients/resourceserver"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/db"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/evaluator"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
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
	if err := setupInventory(config); err != nil {
		return err
	}
	server := api.NewPerformanceServer(config)
	cfg := commonserver.Config{
		ServiceName: constants.PerformanceServerCmd, Swagger: swagger, Version: api.CurrentVersion,
		BaseURL: constants.O2IMSPerformanceBaseURL, APIPath: constants.O2IMSPerformanceAPIPath,
		Common: &config.CommonServerConfig, Register: server.Register,
	}
	var pool *pgxpool.Pool
	cfg.Setup = func(ctx context.Context) error {
		if server.ValidateCallback == nil {
			oauth, err := config.CreateOAuthConfig(ctx)
			if err != nil {
				return fmt.Errorf("configure performance callbacks: %w", err)
			}
			factory := notifier.NewClientFactory(oauth)
			server.ValidateCallback = func(ctx context.Context, callback string) error {
				return commonapi.ValidateCallbackURL(ctx, factory, callback, config.SmoURL)
			}
		}
		if server.ConfigurationRepository != nil {
			return nil
		}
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
		// Enable the remaining operations when the concrete store implements
		// the job and subscription repository contract.
		server.Repository, _ = server.ConfigurationRepository.(repo.Repository)
		return nil
	}
	cfg.Teardown = func() {
		if pool != nil {
			pool.Close()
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

// Build clients without reading live ACM or inventory resources during startup.
func setupInventory(config *api.PerformanceServerConfig) error {
	if config.CollectionInterval != nil && config.Catalog != nil && config.Resolver != nil {
		return nil
	}
	cluster, err := kubeconfig.GetConfig()
	if err != nil {
		return fmt.Errorf("load hub configuration: %w", err)
	}
	if config.CollectionInterval == nil {
		hub, err := dynamic.NewForConfig(cluster)
		if err != nil {
			return fmt.Errorf("create MCO client: %w", err)
		}
		config.CollectionInterval = func(ctx context.Context) (time.Duration, error) {
			return serviceconfig.CollectionInterval(ctx, hub, config.Query.MCOName)
		}
	}
	kube, err := kubernetes.NewForConfig(cluster)
	if err != nil {
		return fmt.Errorf("create inventory clientset: %w", err)
	}
	cc, err := clusterserver.NewClient(kube, ctlrutils.InventoryPerformanceServerName)
	if err != nil {
		return fmt.Errorf("create cluster client: %w", err)
	}
	rc, err := resourceserver.NewClient(kube, ctlrutils.InventoryPerformanceServerName)
	if err != nil {
		return fmt.Errorf("create resource client: %w", err)
	}
	if config.Resolver == nil {
		config.Resolver = resolver.TargetResolver{Resolver: &resolver.Resolver{
			Lister:         &resolver.ClientLister{ClusterClient: cc, ResourceClient: rc},
			BareMetalHosts: resolver.DescriptionBareMetalHosts{},
		}}
	}
	if config.Catalog == nil {
		if config.Types == nil {
			config.Types = &resolver.ClientTypeLister{ClusterClient: cc, ResourceClient: rc}
		}
		store, err := pmdictionary.Load()
		if err != nil {
			return fmt.Errorf("load performance catalog: %w", err)
		}
		querier := thanos.NewClient(config.Query.ThanosQuerierURL, "")
		verified := map[string]map[string]string{}
		for channel, binding := range resolver.LegacyCollectorBindings() {
			verified[channel] = binding.Matchers
		}
		config.Catalog = &pmdictionary.LiveCatalog{Store: store, Allowlists: pmdictionary.ConfigMapAllowlist{Client: kube.CoreV1()},
			Series: querier, VerifiedChannels: verified, CollectionInterval: config.CollectionInterval, Types: config.Types}
		if config.Evaluator == nil {
			config.Evaluator = &evaluator.RangeEvaluator{Catalog: store, Querier: querier}
		}
	}
	return nil
}
