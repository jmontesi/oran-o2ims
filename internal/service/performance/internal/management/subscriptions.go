/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

func SubscriptionInfo(sub models.PerformanceSubscription) pm.PerformanceSubscriptionInfo {
	d := sub.Definition
	return pm.PerformanceSubscriptionInfo{
		PerformanceSubscriptionId: sub.ID, ConsumerPerformanceSubscriptionId: d.ConsumerPerformanceSubscriptionId,
		SubscriptionCriteria: d.SubscriptionCriteria, ReportDeliveryMechanism: d.ReportDeliveryMechanism,
		MeasurementReportingFrequency: d.MeasurementReportingFrequency, Callback: d.Callback, Extensions: d.Extensions,
	}
}

func (s Service) ValidateSubscription(ctx context.Context, d pm.PerformanceSubscriptionData, previousCallback string) error {
	if d.ReportDeliveryMechanism != pm.NOTIFICATION {
		return invalid("Only NOTIFICATION delivery is supported")
	}
	if interval := d.MeasurementReportingFrequency.ReportInterval; interval != nil {
		if err := s.checkInterval(ctx, "reportInterval", *interval); err != nil {
			return err
		}
	}
	if jobs := d.SubscriptionCriteria.JobCriteria; jobs != nil {
		for _, id := range *jobs {
			_, err := s.Job(ctx, id)
			if errors.Is(err, utils.ErrNotFound) {
				return invalid("Unknown job in jobCriteria")
			}
			if err != nil {
				return fmt.Errorf("resolve job reference: %w", err)
			}
		}
	}
	if measures := d.SubscriptionCriteria.MeasurementCriteria; measures != nil {
		for _, id := range *measures {
			_, err := s.Catalog.Lookup(ctx, id)
			if errors.Is(err, pmdictionary.ErrNotFound) {
				return invalid("Unknown definition in measurementCriteria")
			}
			if err != nil {
				return fmt.Errorf("resolve measure reference: %w", err)
			}
		}
	}
	if previousCallback == "" || previousCallback != d.Callback {
		if s.ValidateCallback == nil {
			return ErrUnavailable
		}
		if err := s.ValidateCallback(ctx, d.Callback); err != nil {
			slog.WarnContext(ctx, "Subscription callback validation failed", slog.Any("error", err))
			return invalid("Callback must be a reachable HTTPS endpoint on the configured SMO")
		}
	}
	return nil
}

func (s Service) ValidateSubscriptionPatch(ctx context.Context, current pm.PerformanceSubscriptionData, raw json.RawMessage, schema *openapi3.Schema) error {
	candidate, err := merge(current, raw, schema)
	if err != nil {
		return err
	}
	return s.ValidateSubscription(ctx, candidate, current.Callback)
}

// A failed reporter handoff cannot roll back a committed definition. The
// reporter can reconcile from the repository without duplicating the write.
func (s Service) Sync(ctx context.Context, id uuid.UUID, saved *models.PerformanceSubscription) {
	if s.Reporter == nil {
		return
	}
	var err error
	if saved == nil {
		err = s.Reporter.RemoveSubscription(ctx, id)
	} else {
		err = s.Reporter.SyncSubscription(ctx, *saved)
	}
	if err != nil {
		slog.ErrorContext(ctx, "Reporter could not sync committed subscription", slog.String("subscriptionId", id.String()), slog.Any("error", err))
	}
}
