/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

// DefaultEvaluationConcurrency bounds concurrent subscription evaluations.
const DefaultEvaluationConcurrency = 4

// Repository is the persistence needed by the reporter.
type Repository interface {
	ListJobs(context.Context, repo.PageRequest) (repo.Page[models.MeasurementJob], error)
	GetJob(context.Context, uuid.UUID) (*models.MeasurementJob, error)
	ListSubscriptions(context.Context, repo.PageRequest) (repo.Page[models.PerformanceSubscription], error)
	UpdateJob(context.Context, models.MeasurementJob, ...int64) (*models.MeasurementJob, error)
}

// Config supplies the reporter's collaborators.
type Config struct {
	Repository            Repository
	Catalog               pmdictionary.Catalog
	Resolver              resolver.ScopeResolver
	Evaluator             thanos.Evaluator
	Delivery              Delivery
	CollectionInterval    func(context.Context) (time.Duration, error)
	GlobalCloudID         uuid.UUID
	EvaluationConcurrency int
	Now                   func() time.Time
	NewTicker             func(time.Duration) Ticker
}

type tickFunc func(
	context.Context, models.PerformanceSubscription, map[SeriesKey]SeriesState,
) (map[SeriesKey]SeriesState, error)

// Engine runs one active reporter across subscriptions.
type Engine struct {
	config    Config
	now       func() time.Time
	newTicker func(time.Duration) Ticker
	limiter   chan struct{}

	syncMu  sync.Mutex
	mu      sync.Mutex
	started bool
	ctx     context.Context
	pending map[uuid.UUID]models.PerformanceSubscription
	removed map[uuid.UUID]struct{}
	runners map[uuid.UUID]*subscriptionRunner
	tick    tickFunc
}

// New validates configuration and creates a reporter engine.
func New(config Config) (*Engine, error) {
	switch {
	case config.Repository == nil:
		return nil, fmt.Errorf("repository is required")
	case config.Catalog == nil:
		return nil, fmt.Errorf("catalog is required")
	case config.Resolver == nil:
		return nil, fmt.Errorf("resolver is required")
	case config.Evaluator == nil:
		return nil, fmt.Errorf("evaluator is required")
	case config.Delivery == nil:
		return nil, fmt.Errorf("delivery is required")
	case config.GlobalCloudID == uuid.Nil:
		return nil, fmt.Errorf("global cloud ID is required")
	}
	if config.EvaluationConcurrency <= 0 {
		config.EvaluationConcurrency = DefaultEvaluationConcurrency
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.CollectionInterval == nil {
		config.CollectionInterval = func(context.Context) (time.Duration, error) {
			return serviceconfig.DefaultIntervalFloor, nil
		}
	}
	if config.NewTicker == nil {
		config.NewTicker = newRealTicker
	}
	engine := &Engine{
		config:    config,
		now:       config.Now,
		newTicker: config.NewTicker,
		limiter:   make(chan struct{}, config.EvaluationConcurrency),
		pending:   make(map[uuid.UUID]models.PerformanceSubscription),
		removed:   make(map[uuid.UUID]struct{}),
		runners:   make(map[uuid.UUID]*subscriptionRunner),
	}
	engine.tick = engine.runTick
	return engine, nil
}

type realTicker struct {
	ticker *time.Ticker
}

func (r realTicker) C() <-chan time.Time {
	return r.ticker.C
}

func (r realTicker) Stop() {
	r.ticker.Stop()
}

func newRealTicker(d time.Duration) Ticker {
	if d <= 0 {
		d = serviceconfig.DefaultIntervalFloor
	}
	return realTicker{ticker: time.NewTicker(d)}
}
