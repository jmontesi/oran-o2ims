/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package notifierprovider

import (
	"context"
	"testing"

	"github.com/google/uuid"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/notifier"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
)

type fakeSubscriptionRepository struct {
	pages    map[string]repo.Page[models.PerformanceSubscription]
	sub      *models.PerformanceSubscription
	advanced []uuid.UUID
	sequence []int
}

func (f *fakeSubscriptionRepository) ListSubscriptions(_ context.Context, request repo.PageRequest) (repo.Page[models.PerformanceSubscription], error) {
	return f.pages[request.Next], nil
}

func (f *fakeSubscriptionRepository) GetSubscription(context.Context, uuid.UUID) (*models.PerformanceSubscription, error) {
	return f.sub, nil
}

func (f *fakeSubscriptionRepository) AdvanceSubscriptionCursor(_ context.Context, id uuid.UUID, sequenceID int) error {
	f.advanced = append(f.advanced, id)
	f.sequence = append(f.sequence, sequenceID)
	return nil
}

func testSubscriptionModel(id uuid.UUID, callback string, cursor int) models.PerformanceSubscription {
	consumerID := "consumer-1"
	return models.PerformanceSubscription{
		ID:          id,
		EventCursor: cursor,
		Definition: pm.PerformanceSubscriptionData{
			Callback:                          callback,
			ConsumerPerformanceSubscriptionId: &consumerID,
		},
	}
}

func TestSubscriptionProvider(t *testing.T) {
	g := NewWithT(t)
	firstID, secondID := uuid.New(), uuid.New()
	first := testSubscriptionModel(firstID, "https://smo.example/first", 3)
	second := testSubscriptionModel(secondID, "https://smo.example/second", 7)
	repository := &fakeSubscriptionRepository{
		pages: map[string]repo.Page[models.PerformanceSubscription]{
			"":     {Items: []models.PerformanceSubscription{first}, Next: "next"},
			"next": {Items: []models.PerformanceSubscription{second}},
		},
		sub: &first,
	}
	provider := &SubscriptionProvider{Repository: repository}

	infos, err := provider.GetSubscriptions(t.Context())
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(infos).To(HaveLen(2))
	g.Expect(infos[0].SubscriptionID).To(Equal(firstID))
	g.Expect(infos[0].Callback).To(Equal("https://smo.example/first"))
	g.Expect(infos[0].EventCursor).To(Equal(3))
	g.Expect(*infos[0].ConsumerSubscriptionID).To(Equal("consumer-1"))
	g.Expect(infos[1].SubscriptionID).To(Equal(secondID))
	g.Expect(infos[1].EventCursor).To(Equal(7))

	info, err := provider.GetSubscription(t.Context(), firstID)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(info.SubscriptionID).To(Equal(firstID))

	report := pm.PerformanceMeasurementReport{PerformanceSubscriptionId: firstID}
	notification := &notifier.Notification{Payload: report}
	g.Expect(provider.Matches(&infos[0], notification)).To(BeTrue())
	g.Expect(provider.Matches(&infos[1], notification)).To(BeFalse())
	g.Expect(provider.Matches(&infos[0], &notifier.Notification{Payload: "other"})).To(BeFalse())
	transformed, err := provider.Transform(&infos[0], notification)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(transformed).To(BeIdenticalTo(notification))

	g.Expect(provider.UpdateSubscription(t.Context(), &infos[0])).To(Succeed())
	g.Expect(repository.advanced).To(Equal([]uuid.UUID{firstID}))
	g.Expect(repository.sequence).To(Equal([]int{3}))
}

func TestSubscriptionProviderStopsRepeatedCursor(t *testing.T) {
	g := NewWithT(t)
	first := testSubscriptionModel(uuid.New(), "https://smo.example/first", 0)
	repository := &fakeSubscriptionRepository{
		pages: map[string]repo.Page[models.PerformanceSubscription]{
			"":       {Items: []models.PerformanceSubscription{first}, Next: "repeat"},
			"repeat": {Items: []models.PerformanceSubscription{first}, Next: "repeat"},
		},
	}
	provider := &SubscriptionProvider{Repository: repository}

	_, err := provider.GetSubscriptions(t.Context())
	g.Expect(err).To(HaveOccurred())
	g.Expect(err.Error()).To(ContainSubstring("repeated"))
}
