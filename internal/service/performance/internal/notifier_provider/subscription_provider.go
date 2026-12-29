/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifierprovider

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

// SubscriptionRepository is the persistence needed by the subscription adapter.
type SubscriptionRepository interface {
	ListSubscriptions(context.Context, repo.PageRequest) (repo.Page[models.PerformanceSubscription], error)
	GetSubscription(context.Context, uuid.UUID) (*models.PerformanceSubscription, error)
	AdvanceSubscriptionCursor(context.Context, uuid.UUID, int) error
}

// SubscriptionProvider exposes performance subscriptions to the common notifier.
type SubscriptionProvider struct {
	Repository SubscriptionRepository
}

var _ notifier.SubscriptionProvider = (*SubscriptionProvider)(nil)

func subscriptionInfo(sub models.PerformanceSubscription) notifier.SubscriptionInfo {
	return notifier.SubscriptionInfo{
		SubscriptionID:         sub.ID,
		ConsumerSubscriptionID: sub.Definition.ConsumerPerformanceSubscriptionId,
		Callback:               sub.Definition.Callback,
		EventCursor:            sub.EventCursor,
	}
}

const maxSubscriptionPages = 10000

func (p *SubscriptionProvider) GetSubscriptions(ctx context.Context) ([]notifier.SubscriptionInfo, error) {
	var infos []notifier.SubscriptionInfo
	request := repo.PageRequest{}
	seen := map[string]struct{}{}
	for range maxSubscriptionPages {
		if _, ok := seen[request.Next]; ok {
			return nil, fmt.Errorf("subscription pagination cursor %q repeated", request.Next)
		}
		seen[request.Next] = struct{}{}

		page, err := p.Repository.ListSubscriptions(ctx, request)
		if err != nil {
			return nil, fmt.Errorf("list subscriptions: %w", err)
		}
		for _, sub := range page.Items {
			infos = append(infos, subscriptionInfo(sub))
		}
		if page.Next == "" {
			return infos, nil
		}
		request = repo.PageRequest{Next: page.Next}
	}
	return nil, fmt.Errorf("subscription pagination exceeded %d pages", maxSubscriptionPages)
}

func (p *SubscriptionProvider) GetSubscription(ctx context.Context, id uuid.UUID) (*notifier.SubscriptionInfo, error) {
	sub, err := p.Repository.GetSubscription(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get subscription: %w", err)
	}
	info := subscriptionInfo(*sub)
	return &info, nil
}

func (p *SubscriptionProvider) Matches(subscription *notifier.SubscriptionInfo, notification *notifier.Notification) bool {
	switch report := notification.Payload.(type) {
	case pm.PerformanceMeasurementReport:
		return report.PerformanceSubscriptionId == subscription.SubscriptionID
	case *pm.PerformanceMeasurementReport:
		return report != nil && report.PerformanceSubscriptionId == subscription.SubscriptionID
	default:
		return false
	}
}

// UpdateSubscription exists for the common notifier's legacy path. The
// performance provider uses confirmed acknowledgment, so normal completion
// does not call it.
func (p *SubscriptionProvider) UpdateSubscription(ctx context.Context, subscription *notifier.SubscriptionInfo) error {
	if err := p.Repository.AdvanceSubscriptionCursor(ctx, subscription.SubscriptionID, subscription.EventCursor); err != nil {
		return fmt.Errorf("advance subscription cursor: %w", err)
	}
	return nil
}

func (p *SubscriptionProvider) Transform(_ *notifier.SubscriptionInfo, notification *notifier.Notification) (*notifier.Notification, error) {
	return notification, nil
}
