/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package notifierprovider supplies report delivery adapters for the reporter.
package notifierprovider

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
)

// OutboxDelivery queues NOTIFICATION reports for the common/notifier worker.
// The report identifies the sole subscription eligible for delivery.
type OutboxDelivery struct {
	Outbox repo.NotificationOutbox
}

var _ reporter.Delivery = OutboxDelivery{}

func (d OutboxDelivery) Deliver(ctx context.Context, report pm.PerformanceMeasurementReport) error {
	if err := d.Outbox.EnqueueReport(ctx, report); err != nil {
		return fmt.Errorf("enqueue report for subscription %s: %w", report.PerformanceSubscriptionId, err)
	}
	return nil
}

// StreamProducer delivers the same report over the subscription's streaming
// session. Release the session on removal or a delivery mechanism change.
type StreamProducer interface {
	reporter.Delivery
	CloseSubscription(ctx context.Context, subscriptionID uuid.UUID) error
}
