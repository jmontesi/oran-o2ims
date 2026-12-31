/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifier

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	commonapi "github.com/openshift-kni/oran-o2ims/api/common"
)

type failingNotificationProvider struct {
	stubNotificationProvider
	err error
}

func (f *failingNotificationProvider) GetNotifications(context.Context) ([]Notification, error) {
	return nil, f.err
}

type failAfterClientProvider struct {
	mu        sync.Mutex
	remaining int
}

func (f *failAfterClientProvider) NewClient(context.Context, commonapi.AuthType) (*http.Client, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.remaining == 0 {
		return nil, errors.New("client setup failed")
	}
	f.remaining--
	return http.DefaultClient, nil
}

func TestShutdownWaitsForWorkers(t *testing.T) {
	n := &Notifier{workers: map[uuid.UUID]*SubscriptionWorker{}}
	started := make(chan struct{})
	release := make(chan struct{})
	n.startWorker(func() {
		close(started)
		<-release
	})
	<-started

	done := make(chan struct{})
	go func() {
		n.shutdownWorkers()
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("shutdown returned before the worker exited")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not wait for the worker")
	}
}

func TestRunInitFailureStopsWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := SubscriptionInfo{SubscriptionID: uuid.New(), Callback: "http://127.0.0.1/callback"}
	n := NewNotifier(
		&stubSubscriptionProvider{subscriptions: []SubscriptionInfo{sub}},
		&failingNotificationProvider{err: errors.New("load events failed")},
		&stubClientProvider{client: http.DefaultClient},
	)
	if err := n.Run(ctx); err == nil {
		t.Fatal("expected initialization error")
	}
	if len(n.workers) != 0 {
		t.Fatalf("workers map not cleared: %d entries", len(n.workers))
	}
	done := make(chan struct{})
	go func() {
		n.workerWg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("workers leaked after initialization failure")
	}
}

func TestRunPartialWorkerLoadFailureStopsWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	subscriptions := []SubscriptionInfo{
		{SubscriptionID: uuid.New(), Callback: "http://127.0.0.1/first"},
		{SubscriptionID: uuid.New(), Callback: "http://127.0.0.1/second"},
	}
	n := NewNotifier(
		&stubSubscriptionProvider{subscriptions: subscriptions},
		&stubNotificationProvider{},
		&failAfterClientProvider{remaining: 1},
	)
	n.pendingUpdates[uuid.New()] = struct{}{}

	if err := n.Run(ctx); err == nil {
		t.Fatal("expected initialization error")
	}
	if len(n.workers) != 0 {
		t.Fatalf("workers map not cleared: %d entries", len(n.workers))
	}
	if len(n.pendingUpdates) != 0 {
		t.Fatalf("pending updates not cleared: %d entries", len(n.pendingUpdates))
	}
}
