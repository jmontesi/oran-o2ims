/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

type recordingReporter struct {
	started chan context.Context
	synced  chan models.PerformanceSubscription
	removed chan uuid.UUID
}

func (r *recordingReporter) Start(ctx context.Context) error {
	if r.started != nil {
		r.started <- ctx
	}
	return nil
}

func (r *recordingReporter) SyncSubscription(_ context.Context, sub models.PerformanceSubscription) error {
	if r.synced != nil {
		r.synced <- sub
	}
	return nil
}

func (r *recordingReporter) RemoveSubscription(_ context.Context, id uuid.UUID) error {
	if r.removed != nil {
		r.removed <- id
	}
	return nil
}

func TestHolderRequiresReporter(t *testing.T) {
	h := NewHolder()
	err := h.SyncSubscription(context.Background(), models.PerformanceSubscription{ID: uuid.New()})
	if !errors.Is(err, ErrReporterNotReady) {
		t.Fatalf("expected ErrReporterNotReady, got %v", err)
	}
}

func TestHolderForwardsToInstalledReporter(t *testing.T) {
	h := NewHolder()
	fake := &recordingReporter{synced: make(chan models.PerformanceSubscription, 1)}
	h.Set(fake)
	sub := models.PerformanceSubscription{ID: uuid.New()}
	if err := h.SyncSubscription(context.Background(), sub); err != nil {
		t.Fatal(err)
	}
	if got := <-fake.synced; got.ID != sub.ID {
		t.Fatalf("got %s, want %s", got.ID, sub.ID)
	}
}
