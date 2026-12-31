/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

type subscriptionRunner struct {
	engine       *Engine
	subscription models.PerformanceSubscription
	state        map[SeriesKey]SeriesState
	cancel       context.CancelFunc
	done         chan struct{}
}

func (r *subscriptionRunner) run(ctx context.Context) {
	defer close(r.done)
	// The ticker cadence is fixed for this runner's lifetime. Each tick still
	// reads the current ACM floor for its query window and step; syncing the
	// subscription or restarting the service picks up a new ticker cadence.
	ticker := r.engine.newTicker(r.engine.effectiveInterval(ctx, r.subscription))
	defer ticker.Stop()

	r.tick(ctx)
	for {
		select {
		case <-ticker.C():
			r.tick(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (r *subscriptionRunner) tick(ctx context.Context) {
	next, err := r.engine.runTickAndCommit(ctx, r.subscription, r.state)
	if err != nil {
		if ctx.Err() == nil {
			slog.ErrorContext(ctx, "Reporter tick failed",
				slog.String("subscriptionId", r.subscription.ID.String()),
				slog.Any("error", err))
		}
		return
	}
	r.state = next
}

func (r *subscriptionRunner) stop() {
	r.cancel()
}

func (r *subscriptionRunner) wait() {
	<-r.done
}

// Start loads subscriptions and runs until the context is canceled.
func (e *Engine) Start(ctx context.Context) error {
	e.syncMu.Lock()
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		e.syncMu.Unlock()
		return ErrAlreadyStarted
	}
	e.started = true
	e.ctx = ctx
	e.mu.Unlock()

	subscriptions, err := e.loadSubscriptions(ctx)
	if err != nil {
		e.mu.Lock()
		e.started = false
		e.ctx = nil
		e.mu.Unlock()
		e.syncMu.Unlock()
		return err
	}

	e.mu.Lock()
	pending := e.pending
	e.pending = make(map[uuid.UUID]models.PerformanceSubscription)
	removed := e.removed
	e.removed = make(map[uuid.UUID]struct{})
	e.mu.Unlock()

	for id, sub := range subscriptions {
		if _, skip := removed[id]; skip {
			continue
		}
		if replacement, found := pending[id]; found {
			sub = replacement
			delete(pending, id)
		}
		e.startRunnerIfCurrent(sub)
	}
	for id, sub := range pending {
		if _, skip := removed[id]; skip {
			continue
		}
		e.startRunnerIfCurrent(sub)
	}
	e.syncMu.Unlock()

	<-ctx.Done()

	e.syncMu.Lock()
	e.mu.Lock()
	runners := e.runners
	e.runners = make(map[uuid.UUID]*subscriptionRunner)
	e.started = false
	e.ctx = nil
	e.mu.Unlock()
	for _, runner := range runners {
		runner.stop()
	}
	for _, runner := range runners {
		runner.wait()
	}
	e.syncMu.Unlock()
	return nil
}

func (e *Engine) loadSubscriptions(ctx context.Context) (map[uuid.UUID]models.PerformanceSubscription, error) {
	subscriptions := make(map[uuid.UUID]models.PerformanceSubscription)
	request := repo.PageRequest{}
	seen := make(map[string]struct{})
	for {
		if _, found := seen[request.Next]; found {
			return nil, fmt.Errorf("list subscriptions: repeated page cursor")
		}
		seen[request.Next] = struct{}{}
		page, err := e.config.Repository.ListSubscriptions(ctx, request)
		if err != nil {
			return nil, fmt.Errorf("list subscriptions: %w", err)
		}
		for _, sub := range page.Items {
			subscriptions[sub.ID] = sub
		}
		if page.Next == "" {
			return subscriptions, nil
		}
		request.Next = page.Next
	}
}

func (e *Engine) startRunnerIfCurrent(sub models.PerformanceSubscription) {
	if sub.ID == uuid.Nil || sub.Definition.ReportDeliveryMechanism != pm.NOTIFICATION {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, found := e.runners[sub.ID]; found {
		return
	}
	e.startRunnerLocked(sub)
}

func (e *Engine) startRunnerLocked(sub models.PerformanceSubscription) {
	ctx, cancel := context.WithCancel(e.ctx)
	runner := &subscriptionRunner{
		engine:       e,
		subscription: sub,
		state:        make(map[SeriesKey]SeriesState),
		cancel:       cancel,
		done:         make(chan struct{}),
	}
	e.runners[sub.ID] = runner
	go runner.run(ctx)
}

// SyncSubscription adds or replaces a subscription's runner.
func (e *Engine) SyncSubscription(_ context.Context, sub models.PerformanceSubscription) error {
	if sub.ID == uuid.Nil {
		return fmt.Errorf("subscription ID is required")
	}
	if sub.Definition.ReportDeliveryMechanism != pm.NOTIFICATION {
		return fmt.Errorf("unsupported report delivery mechanism %q", sub.Definition.ReportDeliveryMechanism)
	}

	e.syncMu.Lock()
	defer e.syncMu.Unlock()

	e.mu.Lock()
	if !e.started {
		e.pending[sub.ID] = sub
		delete(e.removed, sub.ID)
		e.mu.Unlock()
		return nil
	}
	old := e.runners[sub.ID]
	delete(e.runners, sub.ID)
	e.mu.Unlock()

	if old != nil {
		old.stop()
		old.wait()
	}

	e.mu.Lock()
	e.startRunnerLocked(sub)
	e.mu.Unlock()
	return nil
}

// RemoveSubscription stops and removes a subscription's runner.
func (e *Engine) RemoveSubscription(_ context.Context, id uuid.UUID) error {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()

	e.mu.Lock()
	delete(e.pending, id)
	e.removed[id] = struct{}{}
	old := e.runners[id]
	delete(e.runners, id)
	e.mu.Unlock()

	if old != nil {
		old.stop()
		old.wait()
	}
	return nil
}

func (e *Engine) effectiveInterval(
	ctx context.Context, sub models.PerformanceSubscription,
) time.Duration {
	floor := serviceconfig.DefaultIntervalFloor
	if e.config.CollectionInterval != nil {
		if configured, err := e.config.CollectionInterval(ctx); err != nil {
			slog.WarnContext(ctx, "Failed to read ACM collection interval", slog.Any("error", err))
		} else if configured > 0 {
			floor = configured
		} else {
			slog.WarnContext(ctx, "ACM collection interval is not positive; using default floor",
				slog.Duration("configured", configured),
				slog.Duration("defaultFloor", serviceconfig.DefaultIntervalFloor))
		}
	}
	interval := floor
	if report := sub.Definition.MeasurementReportingFrequency.ReportInterval; report != nil {
		if configured := secondsDuration(*report); configured > 0 {
			interval = configured
		}
	}
	if interval < floor || interval <= 0 {
		interval = floor
	}
	if interval <= 0 {
		interval = serviceconfig.DefaultIntervalFloor
	}
	return interval
}

func (e *Engine) acquire(ctx context.Context) error {
	select {
	case e.limiter <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("acquire evaluation slot: %w", ctx.Err())
	}
}

func (e *Engine) release() {
	<-e.limiter
}

func (e *Engine) runTickAndCommit(
	ctx context.Context, sub models.PerformanceSubscription, state map[SeriesKey]SeriesState,
) (map[SeriesKey]SeriesState, error) {
	if err := e.acquire(ctx); err != nil {
		return state, err
	}
	defer e.release()
	next, err := e.tick(ctx, sub, state)
	if err != nil {
		return state, err
	}
	return next, nil
}
