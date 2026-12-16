/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package performance

import (
	"fmt"

	"github.com/golang-migrate/migrate/v4/source/iofs"
	ctlrutils "github.com/openshift-kni/oran-o2ims/internal/controllers/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/db"
	performancedb "github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db"
)

// Migrate applies the same embedded baseline exercised by the repository tests.
func Migrate() error {
	driver, err := iofs.New(performancedb.Migrations, "migrations")
	if err != nil {
		return fmt.Errorf("open performance migrations: %w", err)
	}
	if err := db.MigrateFromEnv(ctlrutils.PerformancePasswordEnvName, ctlrutils.InventoryPerformance, ctlrutils.InventoryPerformance, driver); err != nil {
		return fmt.Errorf("migrate performance database: %w", err)
	}
	return nil
}
