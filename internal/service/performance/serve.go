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

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/client-go/dynamic"
	kubeconfig "sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	ctlrutils "github.com/openshift-kni/oran-o2ims/internal/controllers/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/db"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/joblifecycle"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/jobretention"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/listener"
	notifierprovider "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/notifier_provider"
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

type deliveryRuntime struct {
	notifier func(context.Context) error
	listener func(context.Context)
	reporter reporter.Reporter
}

type deliveryRepository interface {
	reporter.Repository
	notifierprovider.SubscriptionRepository
	notifierprovider.OutboxRepository
	listener.OutboxRepository
	repo.NotificationOutbox
}

func ensureReporterHolder(
	config *api.PerformanceServerConfig,
) (reporter.Reporter, *reporter.Holder) {
	if config.Reporter != nil {
		return config.Reporter, nil
	}
	holder := reporter.NewHolder()
	config.Reporter = holder
	return nil, holder
}

func runWithRestart(
	ctx context.Context,
	name string,
	initialBackoff time.Duration,
	run func(context.Context) error,
) {
	backoff := initialBackoff
	if backoff <= 0 {
		backoff = time.Second
	}
	const maxBackoff = 30 * time.Second
	for {
		err := run(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.ErrorContext(ctx, "Background worker failed",
				slog.String("worker", name), slog.Any("error", err))
		} else {
			slog.WarnContext(ctx, "Background worker exited",
				slog.String("worker", name))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (w *backgroundWorkers) startDelivery(
	ctx context.Context, runtime deliveryRuntime, restartBackoff time.Duration,
) {
	if runtime.notifier != nil {
		w.start(ctx, func(ctx context.Context) {
			runWithRestart(ctx, "notifier", restartBackoff, runtime.notifier)
		})
	}
	if runtime.listener != nil {
		w.start(ctx, runtime.listener)
	}
	if runtime.reporter != nil {
		w.start(ctx, func(ctx context.Context) {
			runWithRestart(ctx, "reporter", restartBackoff, runtime.reporter.Start)
		})
	}
}

func parseGlobalCloudID(value string) (uuid.UUID, bool, error) {
	if value == "" || value == constants.DefaultOCloudID {
		return uuid.Nil, false, nil
	}
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("parse global cloud ID: %w", err)
	}
	if id == uuid.Nil {
		return uuid.Nil, false, nil
	}
	return id, true, nil
}

func buildDeliveryRuntime(
	ctx context.Context,
	config *api.PerformanceServerConfig,
	repository any,
	pool *pgxpool.Pool,
	injected reporter.Reporter,
	holder *reporter.Holder,
) (deliveryRuntime, error) {
	depsPresent := config.Catalog != nil && config.Resolver != nil && config.Evaluator != nil
	globalCloudID := uuid.Nil
	if injected == nil {
		configured := false
		var err error
		globalCloudID, configured, err = parseGlobalCloudID(config.GlobalCloudID)
		if err != nil {
			return deliveryRuntime{}, err
		}
		if !depsPresent {
			return deliveryRuntime{}, nil
		}
		if !configured {
			slog.WarnContext(ctx, "Global cloud ID is not configured; report generation is disabled")
			return deliveryRuntime{}, nil
		}
		if holder == nil {
			return deliveryRuntime{}, fmt.Errorf("reporter holder is required")
		}
	}
	deliveryRepo, ok := repository.(deliveryRepository)
	if !ok {
		if injected != nil {
			return deliveryRuntime{reporter: injected}, nil
		}
		return deliveryRuntime{}, fmt.Errorf("repository does not support report delivery")
	}

	claimerID := uuid.New()
	oauthConfig, err := config.CreateOAuthConfig(ctx)
	if err != nil {
		return deliveryRuntime{}, fmt.Errorf("create delivery OAuth config: %w", err)
	}
	notifierEngine := notifier.NewNotifier(
		&notifierprovider.SubscriptionProvider{Repository: deliveryRepo},
		notifierprovider.NewNotificationProvider(deliveryRepo, claimerID),
		notifier.NewClientFactory(oauthConfig),
	)
	runtime := deliveryRuntime{notifier: notifierEngine.Run}
	if pool != nil {
		runtime.listener = func(ctx context.Context) {
			listener.ListenForPerformancePgChannels(ctx, pool, deliveryRepo, notifierEngine, claimerID)
		}
	}
	if injected != nil {
		runtime.reporter = injected
		return runtime, nil
	}

	engine, err := reporter.New(reporter.Config{
		Repository:         deliveryRepo,
		Catalog:            config.Catalog,
		Resolver:           config.Resolver,
		Evaluator:          config.Evaluator,
		Delivery:           notifierprovider.OutboxDelivery{Outbox: deliveryRepo},
		CollectionInterval: config.CollectionInterval,
		GlobalCloudID:      globalCloudID,
	})
	if err != nil {
		return deliveryRuntime{}, fmt.Errorf("create reporter: %w", err)
	}
	holder.Set(engine)
	runtime.reporter = holder
	return runtime, nil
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
	injected, holder := ensureReporterHolder(config)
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
		runtime, err := buildDeliveryRuntime(ctx, config, server.ConfigurationRepository, pool, injected, holder)
		if err != nil {
			return err
		}
		workers.startDelivery(ctx, runtime, time.Second)
		return nil
	})
	cfg.Teardown = func() {
		workers.stop(workerShutdownTimeout, func() {
			if pool != nil {
				pool.Close()
			}
		})
	}
	if err := commonserver.Serve(cfg); err != nil {
		return fmt.Errorf("performance server: %w", err)
	}
	return nil
}
