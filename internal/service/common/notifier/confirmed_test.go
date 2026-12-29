/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifier

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"
)

type confirmedStubProvider struct {
	notifications []Notification
	deleted       []uuid.UUID
	acknowledged  []uuid.UUID
}

func (p *confirmedStubProvider) GetNotifications(context.Context) ([]Notification, error) {
	return p.notifications, nil
}

func (p *confirmedStubProvider) DeleteNotification(_ context.Context, id uuid.UUID) error {
	p.deleted = append(p.deleted, id)
	return nil
}

func (p *confirmedStubProvider) AcknowledgeNotification(_ context.Context, id uuid.UUID) error {
	p.acknowledged = append(p.acknowledged, id)
	return nil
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
	g.Expect(provider.deleted).To(BeEmpty())
	g.Expect(subscriptions.updated).To(BeEmpty())
	g.Expect(worker.subscription.EventCursor).To(BeZero())
}

func TestConfirmedFailurePausesWorkerQueue(t *testing.T) {
	g := NewWithT(t)
	worker := &SubscriptionWorker{
		subscription:                   &SubscriptionInfo{SubscriptionID: uuid.New()},
		workQueue:                      []*Notification{{SequenceID: 1}, {SequenceID: 2}},
		subscriptionJobCompleteChannel: make(chan *SubscriptionJobComplete, 1),
		confirmed:                      true,
		ctx:                            t.Context(),
		logger:                         slog.Default(),
	}
	worker.handleCurrentEventCompletion(&SubscriptionJobComplete{Success: false, sequenceID: 1})
	g.Expect(worker.workQueue).To(HaveLen(2))
	g.Expect(<-worker.subscriptionJobCompleteChannel).ToNot(BeNil())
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

func TestConfirmedNoMatchingWorkerLeavesReportPending(t *testing.T) {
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
}
