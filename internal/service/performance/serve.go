/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package performance

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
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
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/joblifecycle"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/jobretention"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

// workerShutdownTimeout bounds how long Teardown waits for background workers
// before closing the database pool.
const workerShutdownTimeout = 29 * time.Second

// workerRepository is the subset of repository operations the background
// workers need.
type workerRepository interface {
	jobretention.Repository
	joblifecycle.Repository
}

// backgroundWorkers tracks periodic workers so shutdown can stop them before
// releasing the resources they use.
type backgroundWorkers struct {
	wg sync.WaitGroup
}

func (w *backgroundWorkers) start(ctx context.Context, task func(context.Context)) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		task(ctx)
	}()
}

func (w *backgroundWorkers) wait(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (w *backgroundWorkers) stop(timeout time.Duration, closeFn func()) {
	if !w.wait(timeout) {
		slog.Warn("Timed out waiting for performance background workers")
	}
	closeFn()
}

// startRepository starts the workers supported by repository. A repository
// that only implements configuration storage starts no background work.
func (w *backgroundWorkers) startRepository(ctx context.Context, repository any) {
	r, ok := repository.(workerRepository)
	if !ok {
		slog.DebugContext(ctx, "Repository does not support background workers")
		return
	}
	w.start(ctx, func(ctx context.Context) {
		(&jobretention.Worker{Repository: r}).Start(ctx, jobretention.CleanupInterval)
	})
	w.start(ctx, func(ctx context.Context) {
		(&joblifecycle.Worker{Repository: r}).Start(ctx, joblifecycle.CheckInterval)
	})
}

// chainSetup runs second after first succeeds. A nil first is just second.
func chainSetup(first, second func(context.Context) error) func(context.Context) error {
	if first == nil {
		return second
	}
	return func(ctx context.Context) error {
		if err := first(ctx); err != nil {
			return err
		}
		return second(ctx)
	}
}

func reporterBackground(r reporter.Reporter) func(context.Context) error {
	if r == nil {
		return nil
	}
	return r.Start
}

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
	var workers backgroundWorkers
	var pool *pgxpool.Pool
	if server.ConfigurationRepository == nil {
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
	}
	// Start workers from whichever repository is in use, whether this server
	// created it or a caller injected it.
	cfg.Setup = chainSetup(cfg.Setup, func(ctx context.Context) error {
		workers.startRepository(ctx, server.ConfigurationRepository)
		return nil
	})
	cfg.Teardown = func() {
		workers.stop(workerShutdownTimeout, func() {
			if pool != nil {
				pool.Close()
			}
		})
	}
	cfg.Background = reporterBackground(config.Reporter)
	if err := commonserver.Serve(cfg); err != nil {
		return fmt.Errorf("performance server: %w", err)
	}
	return nil
}
