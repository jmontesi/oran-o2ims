/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifierprovider

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

type captureOutbox struct {
	repo.NotificationOutbox
	report pm.PerformanceMeasurementReport
	err    error
}

func (c *captureOutbox) EnqueueReport(_ context.Context, report pm.PerformanceMeasurementReport) error {
	c.report = report
	return c.err
}

func TestOutboxDelivery(t *testing.T) {
	outbox := &captureOutbox{}
	delivery := OutboxDelivery{Outbox: outbox}
	report := pm.PerformanceMeasurementReport{PerformanceSubscriptionId: uuid.New()}
	if err := delivery.Deliver(t.Context(), report); err != nil || outbox.report.PerformanceSubscriptionId != report.PerformanceSubscriptionId {
		t.Fatalf("delivery lost subscription identity: %v", err)
	}
	outbox.err = errors.New("database unavailable")
	if err := delivery.Deliver(t.Context(), report); !errors.Is(err, outbox.err) {
		t.Fatalf("expected enqueue error, got %v", err)
	}
}
