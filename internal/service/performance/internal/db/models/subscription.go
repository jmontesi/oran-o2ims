/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models

import (
	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
)

// PerformanceSubscription persists the consumer's reporting preferences and
// the delivery cursor that tracks confirmed report delivery.
type PerformanceSubscription struct {
	ID          uuid.UUID                      `db:"id"`
	Version     int64                          `db:"version"`
	Definition  pm.PerformanceSubscriptionData `db:"definition"`
	EventCursor int                            `db:"event_cursor"`
}

func (PerformanceSubscription) TableName() string  { return "performance_subscription" }
func (PerformanceSubscription) PrimaryKey() string { return "id" }
func (PerformanceSubscription) OnConflict() string { return "" }
