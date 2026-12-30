/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package listener wakes performance report delivery from committed outbox
// notifications and periodic recovery scans.
package listener

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	commonlistener "github.com/openshift-kni/oran-o2ims/internal/service/common/listener"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

// CatchUpInterval bounds how long a missed notification can delay delivery.
const CatchUpInterval = time.Minute

// OutboxRepository is the persistence needed by the performance listener.
type OutboxRepository interface {
	ClaimPendingReports(ctx context.Context, claimerID uuid.UUID, limit int) ([]models.OutboxEntry, error)
	ReleaseReportClaim(ctx context.Context, claimerID, reportID uuid.UUID) error
	ExpireReports(ctx context.Context) (int64, error)
}

// NotificationSink accepts claimed reports for delivery.
type NotificationSink interface {
	Notify(ctx context.Context, notification *notifier.Notification)
}

// Listener claims pending outbox reports and hands them to the notifier.
// The mutex serializes recovery scans so notification, connect, and periodic
// triggers cannot claim concurrently.
type Listener struct {
	repository OutboxRepository
	sink       NotificationSink
	claimerID  uuid.UUID
	batchSize  int
	mu         sync.Mutex
}

// NewListener creates a performance listener using the same claimer ID as the
// notification provider so acknowledgment and release operate on its claims.
func NewListener(repository OutboxRepository, sink NotificationSink, claimerID uuid.UUID) *Listener {
	return &Listener{
		repository: repository,
		sink:       sink,
		claimerID:  claimerID,
		batchSize:  repo.OutboxClaimBatchSize,
	}
}

// Recover first expires reports that exceeded the retention age, then
// claims pending reports in bounded batches, oldest report per subscription
// first, and passes each one to the notifier. It stops at the first empty
// batch. Context cancellation stops the scan without further claims.
func (l *Listener) Recover(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Expire before claiming so a reconnect cannot replay reports that are
	// already beyond the retention limit.
	if ctx.Err() != nil {
		return nil
	}
	if _, err := l.repository.ExpireReports(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("expire reports: %w", err)
	}

	// A sink may release its claim synchronously. Remember reports already
	// sent in this scan so a released report is not notified twice, and stop
	// when a claim batch contains only reports already seen.
	notified := make(map[uuid.UUID]struct{})
	for {
		if ctx.Err() != nil {
			return nil
		}
		entries, err := l.repository.ClaimPendingReports(ctx, l.claimerID, l.batchSize)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("claim pending reports: %w", err)
		}
		if len(entries) == 0 {
			break
		}
		newReports := 0
		for i := range entries {
			if ctx.Err() != nil {
				return nil
			}
			if _, found := notified[entries[i].ID]; found {
				// The sink released this report during the scan and the claim
				// query picked it up again. Release the fresh lease so the next
				// recovery scan can retry it immediately.
				if err := l.repository.ReleaseReportClaim(ctx, l.claimerID, entries[i].ID); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return fmt.Errorf("release duplicate report claim: %w", err)
				}
				continue
			}
			l.sink.Notify(ctx, &notifier.Notification{
				NotificationID: entries[i].ID,
				SequenceID:     entries[i].SequenceID,
				Payload:        entries[i].Report,
			})
			notified[entries[i].ID] = struct{}{}
			newReports++
		}
		if newReports == 0 {
			break
		}
	}
	return nil
}

// ListenForPerformancePgChannels registers the outbox channel, starts the
// shared listener manager, runs one immediate recovery scan, and blocks until
// the context is canceled.
func ListenForPerformancePgChannels(ctx context.Context, pool *pgxpool.Pool,
	repository OutboxRepository, sink NotificationSink, claimerID uuid.UUID) {
	slog.InfoContext(ctx, "Starting PostgreSQL listener for performance server")

	performanceListener := NewListener(repository, sink, claimerID)
	manager := commonlistener.NewListenerManager(pool)
	manager.RegisterListenerWithConfig(repo.OutboxChannel, commonlistener.ChannelConfig{
		Handler: func(ctx context.Context, _ *pgconn.Notification) error {
			return performanceListener.Recover(ctx)
		},
		CatchUpFunc:      performanceListener.Recover,
		CatchUpInterval:  CatchUpInterval,
		CatchUpOnConnect: true,
	})

	manager.StartListeners(ctx)

	if err := performanceListener.Recover(ctx); err != nil {
		slog.ErrorContext(ctx, "Failed to recover pending performance reports", slog.Any("error", err))
	}

	<-ctx.Done()
	slog.InfoContext(ctx, "PostgreSQL listener for performance server shutting down")
	manager.Wait()
}
