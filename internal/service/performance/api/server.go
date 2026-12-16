/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"context"
	"net/http"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	commonapi "github.com/openshift-kni/oran-o2ims/internal/service/common/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/alarms"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	notifierprovider "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/notifier_provider"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

const CurrentVersion = "2.3.0"

// PerformanceServerConfig supplies the collaborators for each workstream.
// During scaffolding, unimplemented operations need no external connections.
type PerformanceServerConfig struct {
	svcutils.CommonServerConfig
	Query          serviceconfig.Config
	GlobalCloudID  string
	Repository     repo.Repository
	Catalog        pmdictionary.Catalog
	Resolver       resolver.ScopeResolver
	Evaluator      thanos.Evaluator
	Reporter       reporter.Reporter
	StreamProducer notifierprovider.StreamProducer
	AlarmReporter  alarms.AlarmReporter
}

type PerformanceServer struct {
	Config *PerformanceServerConfig
}

var _ pm.StrictServerInterface = (*PerformanceServer)(nil)

func NewPerformanceServer(config *PerformanceServerConfig) *PerformanceServer {
	return &PerformanceServer{Config: config}
}

// Register installs the generated strict routes with the shared service middleware.
func (s *PerformanceServer) Register(mux *http.ServeMux, mws []middleware.Middleware) {
	strict := pm.NewStrictHandlerWithOptions(s, nil, pm.StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  middleware.GetOranReqErrFunc(),
		ResponseErrorHandlerFunc: middleware.GetOranRespErrFunc(),
	})
	pm.HandlerWithOptions(strict, pm.StdHTTPServerOptions{
		BaseRouter:       mux,
		Middlewares:      commonserver.HandlerFuncs[pm.MiddlewareFunc](mws),
		ErrorHandlerFunc: middleware.GetOranReqErrFunc(),
	})
}

func (s *PerformanceServer) GetAllVersions(context.Context, pm.GetAllVersionsRequestObject) (pm.GetAllVersionsResponseObject, error) {
	return pm.GetAllVersions200JSONResponse(commonapi.Versions(CurrentVersion, constants.O2IMSPerformanceBaseURL+"/")), nil
}

func (s *PerformanceServer) GetMinorVersions(context.Context, pm.GetMinorVersionsRequestObject) (pm.GetMinorVersionsResponseObject, error) {
	return pm.GetMinorVersions200JSONResponse(commonapi.Versions(CurrentVersion, constants.O2IMSPerformanceBaseURL+"/")), nil
}

func notImplemented() pm.Error501ApplicationProblemPlusJSONResponse {
	return pm.Error501ApplicationProblemPlusJSONResponse{Status: http.StatusNotImplemented, Detail: "This operation is not implemented in the performance-server PoC."}
}

func (s *PerformanceServer) ListMeasurementJobs(context.Context, pm.ListMeasurementJobsRequestObject) (pm.ListMeasurementJobsResponseObject, error) {
	return pm.ListMeasurementJobs501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) CreateMeasurementJob(context.Context, pm.CreateMeasurementJobRequestObject) (pm.CreateMeasurementJobResponseObject, error) {
	return pm.CreateMeasurementJob501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) DeleteMeasurementJob(context.Context, pm.DeleteMeasurementJobRequestObject) (pm.DeleteMeasurementJobResponseObject, error) {
	return pm.DeleteMeasurementJob501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) GetMeasurementJob(context.Context, pm.GetMeasurementJobRequestObject) (pm.GetMeasurementJobResponseObject, error) {
	return pm.GetMeasurementJob501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) PatchMeasurementJob(context.Context, pm.PatchMeasurementJobRequestObject) (pm.PatchMeasurementJobResponseObject, error) {
	return pm.PatchMeasurementJob501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) ResumeMeasurementJob(context.Context, pm.ResumeMeasurementJobRequestObject) (pm.ResumeMeasurementJobResponseObject, error) {
	return pm.ResumeMeasurementJob501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) SuspendMeasurementJob(context.Context, pm.SuspendMeasurementJobRequestObject) (pm.SuspendMeasurementJobResponseObject, error) {
	return pm.SuspendMeasurementJob501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) ListDictionaries(context.Context, pm.ListDictionariesRequestObject) (pm.ListDictionariesResponseObject, error) {
	return pm.ListDictionaries501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) GetDictionary(context.Context, pm.GetDictionaryRequestObject) (pm.GetDictionaryResponseObject, error) {
	return pm.GetDictionary501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) GetServiceConfiguration(context.Context, pm.GetServiceConfigurationRequestObject) (pm.GetServiceConfigurationResponseObject, error) {
	return pm.GetServiceConfiguration501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) PatchServiceConfiguration(context.Context, pm.PatchServiceConfigurationRequestObject) (pm.PatchServiceConfigurationResponseObject, error) {
	return pm.PatchServiceConfiguration501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) PutServiceConfiguration(context.Context, pm.PutServiceConfigurationRequestObject) (pm.PutServiceConfigurationResponseObject, error) {
	return pm.PutServiceConfiguration501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) ListSubscriptions(context.Context, pm.ListSubscriptionsRequestObject) (pm.ListSubscriptionsResponseObject, error) {
	return pm.ListSubscriptions501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) CreateSubscription(context.Context, pm.CreateSubscriptionRequestObject) (pm.CreateSubscriptionResponseObject, error) {
	return pm.CreateSubscription501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) DeleteSubscription(context.Context, pm.DeleteSubscriptionRequestObject) (pm.DeleteSubscriptionResponseObject, error) {
	return pm.DeleteSubscription501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) GetSubscription(context.Context, pm.GetSubscriptionRequestObject) (pm.GetSubscriptionResponseObject, error) {
	return pm.GetSubscription501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}

func (s *PerformanceServer) PatchSubscription(context.Context, pm.PatchSubscriptionRequestObject) (pm.PatchSubscriptionResponseObject, error) {
	return pm.PatchSubscription501ApplicationProblemPlusJSONResponse{Error501ApplicationProblemPlusJSONResponse: notImplemented()}, nil
}
