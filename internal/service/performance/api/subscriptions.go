/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"context"

	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/management"
)

func (s *PerformanceServer) ListSubscriptions(ctx context.Context, req pm.ListSubscriptionsRequestObject) (pm.ListSubscriptionsResponseObject, error) {
	p := req.Params
	q, err := management.Select(s.schemas["PerformanceSubscriptionInfo"].Value, constants.PerformanceSubscriptionsPath, p.AllFields, p.Fields, p.ExcludeFields, p.ExcludeDefault, p.Filter, p.NextpageOpaqueMarker)
	if err != nil {
		return failure(ctx, err), nil
	}
	items, link, err := s.Subscriptions(ctx, q)
	if err != nil {
		return failure(ctx, err), nil
	}
	return pm.ListSubscriptions200JSONResponse{Body: items, Headers: pm.ListSubscriptions200ResponseHeaders{Link: link}}, nil
}

func (s *PerformanceServer) GetSubscription(ctx context.Context, req pm.GetSubscriptionRequestObject) (pm.GetSubscriptionResponseObject, error) {
	p := req.Params
	q, err := management.Select(s.schemas["PerformanceSubscriptionInfo"].Value, constants.PerformanceSubscriptionsPath, p.AllFields, p.Fields, p.ExcludeFields, p.ExcludeDefault, nil, nil)
	if err != nil {
		return failure(ctx, err), nil
	}
	if s.Repository == nil {
		return failure(ctx, management.ErrUnavailable), nil
	}
	sub, err := s.Repository.GetSubscription(ctx, req.PerformanceSubscriptionId)
	if err != nil {
		return failure(ctx, err), nil
	}
	body, err := management.Project(q, management.SubscriptionInfo(*sub))
	if err != nil {
		return failure(ctx, err), nil
	}
	return pm.GetSubscription200JSONResponse{Body: body, Headers: pm.GetSubscription200ResponseHeaders{ETag: new(versionTag(sub.Version))}}, nil
}

func (s *PerformanceServer) CreateSubscription(ctx context.Context, req pm.CreateSubscriptionRequestObject) (pm.CreateSubscriptionResponseObject, error) {
	if s.Repository == nil {
		return failure(ctx, management.ErrUnavailable), nil
	}
	if err := s.ValidateSubscription(ctx, *req.Body, ""); err != nil {
		return failure(ctx, err), nil
	}
	saved, err := s.Repository.CreateSubscription(ctx, models.PerformanceSubscription{ID: uuid.New(), Definition: *req.Body})
	if err != nil {
		return failure(ctx, err), nil
	}
	s.Sync(ctx, saved.ID, saved)
	return pm.CreateSubscription201JSONResponse{Body: management.SubscriptionInfo(*saved), Headers: pm.CreateSubscription201ResponseHeaders{
		ETag: new(versionTag(saved.Version)), Location: new(constants.O2IMSPerformanceBaseURL + constants.PerformanceSubscriptionsPath + "/" + saved.ID.String()),
	}}, nil
}

func (s *PerformanceServer) PatchSubscription(ctx context.Context, req pm.PatchSubscriptionRequestObject) (pm.PatchSubscriptionResponseObject, error) {
	if s.Repository == nil {
		return failure(ctx, management.ErrUnavailable), nil
	}
	current, err := s.Repository.GetSubscription(ctx, req.PerformanceSubscriptionId)
	if err != nil {
		return failure(ctx, err), nil
	}
	if err := checkVersion(req.Params.IfMatch, current.Version); err != nil {
		return failure(ctx, err), nil
	}
	if err := s.ValidateSubscriptionPatch(ctx, current.Definition, *req.Body, s.schemas["PerformanceSubscriptionData"].Value); err != nil {
		return failure(ctx, err), nil
	}
	saved, err := s.Repository.PatchSubscription(ctx, current.ID, *req.Body, current.Version)
	if err != nil {
		return patchFailure(ctx, req.Params.IfMatch, err), nil
	}
	s.Sync(ctx, saved.ID, saved)
	return pm.PatchSubscription200JSONResponse{Body: management.SubscriptionInfo(*saved), Headers: pm.PatchSubscription200ResponseHeaders{ETag: new(versionTag(saved.Version))}}, nil
}

func (s *PerformanceServer) DeleteSubscription(ctx context.Context, req pm.DeleteSubscriptionRequestObject) (pm.DeleteSubscriptionResponseObject, error) {
	if s.Repository == nil {
		return failure(ctx, management.ErrUnavailable), nil
	}
	if err := s.Repository.DeleteSubscription(ctx, req.PerformanceSubscriptionId); err != nil {
		return failure(ctx, err), nil
	}
	s.Sync(ctx, req.PerformanceSubscriptionId, nil)
	return pm.DeleteSubscription204Response{}, nil
}
