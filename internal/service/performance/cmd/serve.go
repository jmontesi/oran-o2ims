/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"os"

	"github.com/spf13/cobra"

	"github.com/openshift-kni/oran-o2ims/internal/cmd/server"
	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/servercmd"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

const querierFlag = "thanos-querier-url"

func newServeCommand(config *api.PerformanceServerConfig) *cobra.Command {
	cmd, err := servercmd.NewServeCommand(servercmd.ServeOptions{
		ServiceName: "performance", Config: &config.CommonServerConfig,
		Serve: func() error { return performance.Serve(config) },
		ExtraFlags: func(cmd *cobra.Command) error {
			cmd.Flags().StringVar(&config.GlobalCloudID, server.GlobalCloudIDFlagName, constants.DefaultOCloudID, "Global O-Cloud identifier for performance reports")
			cmd.Flags().StringVar(&config.Query.MCOName, "mco-name", "observability", "Name of the hub MultiClusterObservability resource")
			cmd.Flags().StringVar(&config.Query.ThanosQuerierURL, querierFlag, serviceconfig.DefaultQuerierURL, "ACM Thanos Querier URL (PERFORMANCE_THANOS_QUERIER_URL)")
			return nil
		},
	})
	if err != nil {
		panic(err)
	}
	cmd.PreRun = func(cmd *cobra.Command, _ []string) {
		if endpoint, ok := os.LookupEnv("PERFORMANCE_THANOS_QUERIER_URL"); ok && !cmd.Flags().Changed(querierFlag) {
			config.Query.ThanosQuerierURL = endpoint
		}
	}
	return cmd
}
