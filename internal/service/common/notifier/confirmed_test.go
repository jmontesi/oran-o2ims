/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifier

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"
)

type confirmedStubProvider struct {
	notifications []Notification
	deleted       []uuid.UUID
	acknowledged  []uuid.UUID
	released      []uuid.UUID
	ackErr        error
	releaseErr    error
	mu            sync.Mutex
}

func (p *confirmedStubProvider) GetNotifications(context.Context) ([]Notification, error) {
	return p.notifications, nil
}

func (p *confirmedStubProvider) DeleteNotification(_ context.Context, id uuid.UUID) error {
	p.deleted = append(p.deleted, id)
	return nil
}

func (p *confirmedStubProvider) AcknowledgeNotification(_ context.Context, id uuid.UUID) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.acknowledged = append(p.acknowledged, id)
	return p.ackErr
}

func (p *confirmedStubProvider) ReleaseNotification(_ context.Context, id uuid.UUID) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.released = append(p.released, id)
	return p.releaseErr
}

func TestConfirmedDeliverySuccess(t *testing.T) {
	g := NewWithT(t)
	provider := &confirmedStubProvider{}
	subscriptions := &stubSubscriptionProvider{}
	n := NewNotifier(subscriptions, provider, &stubClientProvider{client: http.DefaultClient})
	subID, notificationID := uuid.New(), uuid.New()
	worker := &SubscriptionWorker{subscription: &SubscriptionInfo{SubscriptionID: subID}}
	n.workers[subID] = worker

	err := n.handleSubscriptionJobCompleteEvent(t.Context(), &SubscriptionJobComplete{
		subscriptionID: subID,
		notificationID: notificationID,
		sequenceID:     5,
		Success:        true,
	})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(provider.acknowledged).To(Equal([]uuid.UUID{notificationID}))
	g.Expect(provider.deleted).To(BeEmpty())
	g.Expect(subscriptions.updated).To(BeEmpty())
	g.Expect(worker.subscription.EventCursor).To(Equal(5))
}

func TestConfirmedDeliveryFailure(t *testing.T) {
	g := NewWithT(t)
	provider := &confirmedStubProvider{}
	subscriptions := &stubSubscriptionProvider{}
	n := NewNotifier(subscriptions, provider, &stubClientProvider{client: http.DefaultClient})
	subID, notificationID := uuid.New(), uuid.New()
	worker := &SubscriptionWorker{subscription: &SubscriptionInfo{SubscriptionID: subID}}
	n.workers[subID] = worker

	err := n.handleSubscriptionJobCompleteEvent(t.Context(), &SubscriptionJobComplete{
		subscriptionID: subID,
		notificationID: notificationID,
		sequenceID:     5,
		Success:        false,
	})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(provider.acknowledged).To(BeEmpty())
	g.Expect(provider.released).To(Equal([]uuid.UUID{notificationID}))
	g.Expect(provider.deleted).To(BeEmpty())
	g.Expect(subscriptions.updated).To(BeEmpty())
	g.Expect(worker.subscription.EventCursor).To(BeZero())
}

func TestConfirmedFailureClearsWorkerQueue(t *testing.T) {
	g := NewWithT(t)
	completionChannel := make(chan *SubscriptionJobComplete, 1)
	worker := &SubscriptionWorker{
		subscription: &SubscriptionInfo{SubscriptionID: uuid.New()},
		workQueue: []*Notification{
			{NotificationID: uuid.New(), SequenceID: 1},
			{NotificationID: uuid.New(), SequenceID: 2},
		},
		subscriptionJobCompleteChannel: completionChannel,
		confirmed:                      true,
		ctx:                            t.Context(),
		logger:                         slog.Default(),
	}
	completion := &SubscriptionJobComplete{Success: false, sequenceID: 1}
	worker.handleCurrentEventCompletion(completion)
	g.Expect(worker.workQueue).To(BeEmpty())
	g.Expect(worker.paused).To(BeTrue())
	g.Expect(<-completionChannel).To(Equal(completion))
}

func TestConfirmedAckFailurePausesWorker(t *testing.T) {
	g := NewWithT(t)

	var mu sync.Mutex
	received := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		received++
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	provider := &confirmedStubProvider{ackErr: errors.New("ack failed")}
	n := NewNotifier(&stubSubscriptionProvider{}, provider, &stubClientProvider{client: server.Client()})
	subID := uuid.New()
	worker := &SubscriptionWorker{
		subscription:                   &SubscriptionInfo{SubscriptionID: subID, Callback: server.URL},
		workChannel:                    make(chan struct{}, 1),
		subscriptionJobCompleteChannel: n.subscriptionJobCompleteChannel,
		currentEventDone:               make(chan *SubscriptionJobComplete, 1),
		confirmed:                      true,
		ctx:                            t.Context(),
		logger:                         slog.Default(),
		client:                         server.Client(),
	}
	n.workers[subID] = worker

	// Queue both reports before the worker starts so the second cannot be sent
	// before the first one's acknowledgment fails.
	worker.NewNotification(&Notification{NotificationID: uuid.New(), SequenceID: 1, Payload: map[string]string{"test": "one"}})
	worker.NewNotification(&Notification{NotificationID: uuid.New(), SequenceID: 2, Payload: map[string]string{"test": "two"}})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go worker.Run()
	go func() {
		for {
			select {
			case completion := <-n.subscriptionJobCompleteChannel:
				err := n.handleSubscriptionJobCompleteEvent(ctx, completion)
				if completion.Result != nil {
					completion.Result <- err
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	g.Eventually(func() bool {
		worker.workMutex.Lock()
		defer worker.workMutex.Unlock()
		return worker.paused
	}, 5*time.Second, 10*time.Millisecond).Should(BeTrue())

	worker.workMutex.Lock()
	g.Expect(worker.workQueue).To(BeEmpty())
	worker.workMutex.Unlock()
	g.Expect(worker.subscription.EventCursor).To(BeZero())

	mu.Lock()
	g.Expect(received).To(Equal(1))
	mu.Unlock()
}

func TestRunSendsCompletionResult(t *testing.T) {
	g := NewWithT(t)
	provider := &confirmedStubProvider{ackErr: errors.New("ack failed")}
	n := NewNotifier(&stubSubscriptionProvider{}, provider, &stubClientProvider{client: http.DefaultClient})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		_ = n.Run(ctx)
		close(done)
	}()

	completion := &SubscriptionJobComplete{
		subscriptionID: uuid.New(),
		notificationID: uuid.New(),
		sequenceID:     1,
		Success:        true,
		Result:         make(chan error, 1),
	}
	n.subscriptionJobCompleteChannel <- completion

	var result error
	g.Eventually(completion.Result, 5*time.Second).Should(Receive(&result))
	g.Expect(result).To(HaveOccurred())
	g.Expect(result.Error()).To(ContainSubstring("ack failed"))

	cancel()
	g.Eventually(done, 2*time.Second).Should(BeClosed())
}

func TestPausedWorkerRetriesOldest(t *testing.T) {
	g := NewWithT(t)
	worker := &SubscriptionWorker{
		subscription: &SubscriptionInfo{SubscriptionID: uuid.New()},
		workChannel:  make(chan struct{}, 1),
		paused:       true,
		confirmed:    true,
		ctx:          t.Context(),
		logger:       slog.Default(),
	}
	notification := &Notification{NotificationID: uuid.New(), SequenceID: 3}
	worker.NewNotification(notification)
	g.Expect(worker.paused).To(BeFalse())
	g.Expect(worker.workQueue).To(HaveLen(1))
	g.Expect(worker.workQueue[0]).To(Equal(notification))
	g.Expect(worker.workChannel).To(HaveLen(1))
}

func TestDuplicateNotificationIgnored(t *testing.T) {
	g := NewWithT(t)
	notificationID := uuid.New()
	worker := &SubscriptionWorker{
		subscription: &SubscriptionInfo{SubscriptionID: uuid.New()},
		workQueue: []*Notification{
			{NotificationID: notificationID, SequenceID: 1},
		},
		workChannel: make(chan struct{}, 1),
		confirmed:   true,
		ctx:         t.Context(),
		logger:      slog.Default(),
	}
	worker.NewNotification(&Notification{NotificationID: notificationID, SequenceID: 1})
	g.Expect(worker.workQueue).To(HaveLen(1))
	g.Expect(worker.workChannel).To(BeEmpty())
}

func TestLegacyDuplicateNotificationQueued(t *testing.T) {
	g := NewWithT(t)
	notificationID := uuid.New()
	worker := &SubscriptionWorker{
		subscription: &SubscriptionInfo{SubscriptionID: uuid.New()},
		workQueue: []*Notification{
			{NotificationID: notificationID, SequenceID: 1},
		},
		workChannel: make(chan struct{}, 1),
		ctx:         t.Context(),
		logger:      slog.Default(),
	}
	worker.NewNotification(&Notification{NotificationID: notificationID, SequenceID: 1})
	g.Expect(worker.workQueue).To(HaveLen(2))
	g.Expect(worker.workChannel).To(BeEmpty())
}

func TestLegacyCompletionUnchanged(t *testing.T) {
	g := NewWithT(t)
	provider := &stubNotificationProvider{}
	subscriptions := &stubSubscriptionProvider{}
	n := NewNotifier(subscriptions, provider, &stubClientProvider{client: http.DefaultClient})
	subID, notificationID := uuid.New(), uuid.New()
	worker := &SubscriptionWorker{subscription: &SubscriptionInfo{SubscriptionID: subID}}
	n.workers[subID] = worker

	err := n.handleSubscriptionJobCompleteEvent(t.Context(), &SubscriptionJobComplete{
		subscriptionID: subID,
		notificationID: notificationID,
		sequenceID:     5,
		Success:        false,
	})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(subscriptions.updated).To(HaveLen(1))
	g.Expect(subscriptions.updated[0].EventCursor).To(Equal(5))
	g.Expect(provider.deleted).To(Equal([]uuid.UUID{notificationID}))
}

func TestProcessEventReportsHTTPResult(t *testing.T) {
	g := NewWithT(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	completion := make(chan *SubscriptionJobComplete, 1)
	event := Notification{NotificationID: uuid.New(), SequenceID: 1, Payload: map[string]string{"test": "data"}}
	processEvent(t.Context(), slog.Default(), server.Client(), completion, event, uuid.New(), server.URL)
	g.Expect((<-completion).Success).To(BeTrue())
	server.Close()

	failedCompletion := make(chan *SubscriptionJobComplete, 1)
	processEvent(t.Context(), slog.Default(), server.Client(), failedCompletion, event, uuid.New(), server.URL)
	g.Expect((<-failedCompletion).Success).To(BeFalse())
}

func TestConfirmedNoMatchingWorkerReleasesClaim(t *testing.T) {
	g := NewWithT(t)
	provider := &confirmedStubProvider{}
	n := NewNotifier(&stubSubscriptionProvider{}, provider, &stubClientProvider{client: http.DefaultClient})
	notificationID := uuid.New()

	err := n.handleNotification(t.Context(), &Notification{
		NotificationID: notificationID,
		SequenceID:     1,
		Payload:        map[string]string{"test": "data"},
	})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(provider.deleted).To(BeEmpty())
	g.Expect(provider.released).To(Equal([]uuid.UUID{notificationID}))
}

func TestConfirmedTransformFailureReleasesClaim(t *testing.T) {
	g := NewWithT(t)
	provider := &confirmedStubProvider{}
	subscriptions := &stubSubscriptionProvider{
		matchAll:     true,
		transformErr: errors.New("transform failed"),
	}
	n := NewNotifier(subscriptions, provider, &stubClientProvider{client: http.DefaultClient})
	subID, notificationID := uuid.New(), uuid.New()
	n.workers[subID] = &SubscriptionWorker{subscription: &SubscriptionInfo{SubscriptionID: subID}}

	err := n.handleNotification(t.Context(), &Notification{
		NotificationID: notificationID,
		SequenceID:     1,
		Payload:        map[string]string{"test": "data"},
	})
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(provider.released).To(Equal([]uuid.UUID{notificationID}))
}
