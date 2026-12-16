/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package cmd

import (
	"github.com/spf13/cobra"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance"
)

func newMigrateCommand() *cobra.Command {
	return &cobra.Command{
		Use: "migrate", Short: "Apply performance database migrations", Args: cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error { return performance.Migrate() },
	}
}
