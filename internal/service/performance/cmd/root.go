/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"github.com/spf13/cobra"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/servercmd"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/api"
)

func GetPerformanceRootCmd() *cobra.Command {
	cmd := servercmd.NewRootCommand(constants.PerformanceServerCmd, "Manage the performance server", "Performance server")
	cmd.AddCommand(newServeCommand(&api.PerformanceServerConfig{}), newMigrateCommand())
	return cmd
}
