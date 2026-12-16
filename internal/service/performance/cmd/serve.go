/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/openshift-kni/oran-o2ims/internal/cmd/server"
	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/servercmd"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

const (
	querierFlag  = "thanos-querier-url"
	intervalFlag = "collection-interval-floor"
)

func newServeCommand(config *api.PerformanceServerConfig) *cobra.Command {
	cmd, err := servercmd.NewServeCommand(servercmd.ServeOptions{
		ServiceName: "performance", Config: &config.CommonServerConfig,
		Serve: func() error { return performance.Serve(config) },
		ExtraFlags: func(cmd *cobra.Command) error {
			cmd.Flags().StringVar(&config.GlobalCloudID, server.GlobalCloudIDFlagName, constants.DefaultOCloudID, "Global O-Cloud identifier for performance reports")
			cmd.Flags().StringVar(&config.Query.ThanosQuerierURL, querierFlag, serviceconfig.DefaultQuerierURL, "ACM Thanos Querier URL (PERFORMANCE_THANOS_QUERIER_URL)")
			cmd.Flags().DurationVar(&config.Query.CollectionIntervalFloor, intervalFlag, serviceconfig.DefaultIntervalFloor, "Effective ACM collection interval (PERFORMANCE_COLLECTION_INTERVAL_FLOOR)")
			return nil
		},
	})
	if err != nil {
		panic(err)
	}
	cmd.PreRunE = func(cmd *cobra.Command, _ []string) error {
		for flag, env := range map[string]string{querierFlag: "PERFORMANCE_THANOS_QUERIER_URL", intervalFlag: "PERFORMANCE_COLLECTION_INTERVAL_FLOOR"} {
			if value, ok := os.LookupEnv(env); ok && !cmd.Flags().Changed(flag) {
				if err := cmd.Flags().Set(flag, value); err != nil {
					return fmt.Errorf("invalid %s: %w", env, err)
				}
			}
		}
		return nil
	}
	return cmd
}
