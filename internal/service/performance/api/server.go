/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api

import (
	"context"
	"net/http"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"k8s.io/apimachinery/pkg/util/runtime"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	commonapi "github.com/openshift-kni/oran-o2ims/internal/service/common/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	commonserver "github.com/openshift-kni/oran-o2ims/internal/service/common/server"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/management"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

const CurrentVersion = "2.3.0"

// DefaultRetentionPeriod is the configured retention in days seeded by the baseline.
const DefaultRetentionPeriod = 7

// PerformanceServerConfig supplies the collaborators for each workstream.
type PerformanceServerConfig struct {
	svcutils.CommonServerConfig
	Query              serviceconfig.Config
	CollectionInterval func(context.Context) (time.Duration, error)
	GlobalCloudID      string
	Repository         repo.ManagementRepository
	Catalog            pmdictionary.Catalog
	Types              pmdictionary.TypeLister
	ValidateCallback   func(context.Context, string) error
	Resolver           resolver.ScopeResolver
	Evaluator          thanos.Evaluator
	Reporter           reporter.Reporter
}

type PerformanceServer struct {
	Config *PerformanceServerConfig
	management.Service
	schemas                 openapi3.Schemas
	ConfigurationRepository repo.PerformanceServiceConfigurationRepository
}

var _ pm.StrictServerInterface = (*PerformanceServer)(nil)

func NewPerformanceServer(config *PerformanceServerConfig) *PerformanceServer {
	return &PerformanceServer{Config: config, ConfigurationRepository: config.Repository, Service: management.Service{
		Repository: config.Repository, Catalog: config.Catalog, Types: config.Types, Resolver: config.Resolver,
		CollectionInterval: config.CollectionInterval, Reporter: config.Reporter, ValidateCallback: config.ValidateCallback,
	}}
}

// Register installs the generated strict routes with the shared service middleware.
func (s *PerformanceServer) Register(mux *http.ServeMux, mws []middleware.Middleware) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	strict := pm.NewStrictHandlerWithOptions(s, nil, pm.StrictHTTPServerOptions{
		RequestErrorHandlerFunc:  middleware.GetOranReqErrFunc(),
		ResponseErrorHandlerFunc: middleware.GetOranRespErrFunc(),
	})
	spec, err := pm.GetSwagger()
	runtime.Must(err)
	s.schemas = spec.Components.Schemas
	routes := pm.HandlerWithOptions(strict, pm.StdHTTPServerOptions{
		Middlewares:      commonserver.HandlerFuncs[pm.MiddlewareFunc](mws),
		ErrorHandlerFunc: middleware.GetOranReqErrFunc(),
	})
	mux.Handle(constants.O2IMSPerformanceAPIPath+"/", routes)
	mux.Handle("GET "+constants.O2IMSPerformanceBaseURL+constants.MeasurementJobsPath, middleware.FilterInHandler(routes))
	mux.Handle("GET "+constants.O2IMSPerformanceBaseURL+constants.PerformanceSubscriptionsPath, middleware.FilterInHandler(routes))
}

func (s *PerformanceServer) GetAllVersions(context.Context, pm.GetAllVersionsRequestObject) (pm.GetAllVersionsResponseObject, error) {
	return pm.GetAllVersions200JSONResponse(commonapi.Versions(CurrentVersion, constants.O2IMSPerformanceBaseURL+"/")), nil
}

func (s *PerformanceServer) GetMinorVersions(context.Context, pm.GetMinorVersionsRequestObject) (pm.GetMinorVersionsResponseObject, error) {
	return pm.GetMinorVersions200JSONResponse(commonapi.Versions(CurrentVersion, constants.O2IMSPerformanceBaseURL+"/")), nil
}
