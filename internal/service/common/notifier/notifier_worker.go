/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifier

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	commonapi "github.com/openshift-kni/oran-o2ims/api/common"
)

// maxRetries defines the number of attempts made on each notification
const maxRetries = 5

// retryDelay defines the amount of time between each successive notification attempt
const retryDelay = 10 * time.Second // TODO: increase

// SubscriptionJobComplete is the event sent from the subscription worker to the notifier to report that it has
// successfully sent a notification for the data change event
type SubscriptionJobComplete struct {
	subscriptionID uuid.UUID
	notificationID uuid.UUID
	sequenceID     int
	Success        bool
	// Result receives the outcome of the notifier's completion handling. It is
	// buffered so the notifier never blocks on a worker that does not wait.
	Result chan error
}

// SubscriptionWorker is a placeholder that represents a go routine created to monitor events for a subscription
type SubscriptionWorker struct {
	// subscription is the subscription being monitored for events
	subscription *SubscriptionInfo
	// workChannel is the channel used to send work to the worker
	workChannel chan struct{}
	// subscriptionJobCompleteChannel is the channel to be used to report back to the notifier when an event is complete
	subscriptionJobCompleteChannel chan *SubscriptionJobComplete
	// ctx is the context passed to the go routine.  If the subscription is canceled or the server is stopping the
	// context will be canceled
	ctx context.Context
	// cancel is the CancelFunc associated to the worker context.
	cancel context.CancelFunc
	// workQueue represents the list of work to be done by the worker
	workQueue []*Notification
	// workMutex protects the workQueue from concurrent changes
	workMutex sync.Mutex
	// currentEventDone signals back to the worker that the current event has been processed
	currentEventDone chan *SubscriptionJobComplete
	// client is used to communicate to the subscriber
	client *http.Client
	// logger is used to add info to each log produced by the worker
	logger *slog.Logger
	// confirmed requires a successful send and acknowledgment before the queue
	// advances. Legacy providers keep their existing completion behavior.
	confirmed bool
	// paused is set after a confirmed delivery or acknowledgment failure. The
	// failed report and any later queued reports are dropped; the next
	// notification accepted while paused is treated as the retry.
	paused bool
}

// NewSubscriptionWorker creates a new subscription worker object to service a specific subscription
func NewSubscriptionWorker(ctx context.Context, clientProvider ClientProvider, subscriptionJobCompleteChannel chan *SubscriptionJobComplete,
	subscription *SubscriptionInfo, confirmed bool) (*SubscriptionWorker, error) {
	client, err := clientProvider.NewClient(ctx, commonapi.OAuth)
	if err != nil {
		return nil, fmt.Errorf("failed to setup client: %w", err)
	}

	// Use the default logger with subscription context pre-attached
	logger := slog.Default().With(slog.String("subscription", subscription.SubscriptionID.String()))

	workerCtx, cancel := context.WithCancel(ctx)
	return &SubscriptionWorker{
		subscription:                   subscription,
		workChannel:                    make(chan struct{}, 1),
		subscriptionJobCompleteChannel: subscriptionJobCompleteChannel,
		cancel:                         cancel,
		ctx:                            workerCtx,
		currentEventDone:               make(chan *SubscriptionJobComplete, 1),
		client:                         client,
		logger:                         logger,
		confirmed:                      confirmed,
	}, nil
}

// NewNotification sends a data change event to a subscription worker
func (w *SubscriptionWorker) NewNotification(notification *Notification) {
	w.workMutex.Lock()
	defer w.workMutex.Unlock()

	if w.confirmed {
		for _, queued := range w.workQueue {
			if queued.NotificationID == notification.NotificationID {
				w.logger.Debug("Notification already queued; ignoring duplicate",
					slog.String("notificationID", notification.NotificationID.String()),
					slog.Int("sequenceID", notification.SequenceID))
				return
			}
		}
	}

	if w.paused {
		if len(w.workQueue) != 0 {
			// A paused worker only accepts the retry of the oldest report.
			w.logger.Warn("Subscription worker is paused; ignoring notification",
				slog.String("notificationID", notification.NotificationID.String()),
				slog.Int("sequenceID", notification.SequenceID))
			return
		}
		w.paused = false
		w.logger.Info("Subscription worker resuming with retried notification",
			slog.String("notificationID", notification.NotificationID.String()),
			slog.Int("sequenceID", notification.SequenceID))
	}

	w.workQueue = append(w.workQueue, notification)
	w.logger.Debug("Notification enqueued to work queue", slog.Int("size", len(w.workQueue)))
	if len(w.workQueue) == 1 {
		// If this is the first entry in the queue, then kick the worker to process its queue; otherwise, let it finish
		// processing the queue before kicking it again.
		w.workChannel <- struct{}{}
	}
}

func (w *SubscriptionWorker) GetNotifications() []*Notification {
	w.workMutex.Lock()
	defer w.workMutex.Unlock()
	return w.workQueue
}

// UpdateSubscription replaces the worker's mutable subscription attributes in place under
// the work mutex, preserving the live cursor, work queue, in-flight work, and HTTP client.
// Only the subscriber-facing attributes are updated; the event cursor and subscription id
// are intentionally left untouched. The mutex guards the concurrent read of Callback by the
// worker goroutine (processNextEvent / startup log).
func (w *SubscriptionWorker) UpdateSubscription(latest *SubscriptionInfo) {
	w.workMutex.Lock()
	defer w.workMutex.Unlock()
	w.subscription.Callback = latest.Callback
	w.subscription.Filter = latest.Filter
	w.subscription.ConsumerSubscriptionID = latest.ConsumerSubscriptionID
}

// Shutdown terminates the worker and releases any pending events
func (w *SubscriptionWorker) Shutdown() {
	w.cancel()
}

// Run executes that main loop for the worker handling events as they arrive.
func (w *SubscriptionWorker) Run() {
	// Read Callback under the work mutex: an in-place UpdateSubscription on the notifier
	// goroutine may mutate it concurrently with this startup log.
	w.workMutex.Lock()
	startupCallback := w.subscription.Callback
	w.workMutex.Unlock()
	w.logger.Info("Subscription worker started", slog.String("callback", startupCallback))

	for {
		select {
		case e := <-w.currentEventDone:
			w.handleCurrentEventCompletion(e)
		case <-w.workChannel:
			w.workMutex.Lock()
			if len(w.workQueue) == 0 {
				w.workMutex.Unlock()
				continue
			}
			w.processNextEvent(w.ctx, w.workQueue[0])
			w.workMutex.Unlock()
		case <-w.ctx.Done():
			w.logger.Info("Subscription worker shutting down")
			return
		}
	}
}

// handleCurrentEventCompletion handles the end of the current event and looks for another event to process.
func (w *SubscriptionWorker) handleCurrentEventCompletion(e *SubscriptionJobComplete) {
	// Forward to the notifier so that it can release it. This may block if the notifier is busy handling other
	// completion jobs or new notifications.  We need to combine this into a select that also checks the context
	// cancellation to ensure that we are not stuck here if the subscription is deleted or the notifier is shutdown
	// while we are waiting to send this response.
	select {
	case w.subscriptionJobCompleteChannel <- e:
	case <-w.ctx.Done():
		w.logger.Info("subscription worker shutting down while sending completion event")
		return
	}

	if w.confirmed {
		if !e.Success {
			// A confirmed provider must not advance past a failed delivery. Drop
			// the in-memory work; the report remains pending in the database.
			w.logger.Warn("Notification delivery failed; pausing subscription queue",
				slog.String("notificationID", e.notificationID.String()),
				slog.Int("sequenceID", e.sequenceID))
			w.pauseQueue()
			return
		}
		if e.Result != nil {
			// Wait for the notifier to acknowledge the report before advancing.
			// An acknowledgment failure pauses the queue just like a failed send
			// so later reports cannot overtake the unacknowledged one.
			select {
			case err := <-e.Result:
				if err != nil {
					w.logger.Warn("Notification acknowledgment failed; pausing subscription queue",
						slog.String("notificationID", e.notificationID.String()),
						slog.Int("sequenceID", e.sequenceID),
						slog.Any("error", err))
					w.pauseQueue()
					return
				}
			case <-w.ctx.Done():
				w.logger.Info("subscription worker shutting down while waiting for acknowledgment")
				return
			}
		}
	}

	// dequeue the completed event and handle the next event
	w.workMutex.Lock()
	defer w.workMutex.Unlock()
	if len(w.workQueue) == 0 {
		w.logger.Debug("No more events to process")
		return
	}
	w.workQueue = w.workQueue[1:]

	if len(w.workQueue) == 0 {
		// No more events
		w.logger.Debug("No more events to process")
		return
	}
	w.logger.Debug("Dequeued notification from work queue", slog.Int("size", len(w.workQueue)))

	w.processNextEvent(w.ctx, w.workQueue[0])
}

// pauseQueue drops all queued work and pauses the worker. The failed report
// remains pending in the database, so a recovery scan can re-dispatch the
// oldest report without allowing later reports to overtake it.
func (w *SubscriptionWorker) pauseQueue() {
	w.workMutex.Lock()
	defer w.workMutex.Unlock()
	w.workQueue = nil
	w.paused = true
}

// processNextEvent looks for the next event to be processed.
func (w *SubscriptionWorker) processNextEvent(ctx context.Context, nextEvent *Notification) {
	// Launch a task to send the notification (or retry on failures)
	go processEvent(ctx, w.logger, w.client, w.currentEventDone, *nextEvent, w.subscription.SubscriptionID, w.subscription.Callback)
}
