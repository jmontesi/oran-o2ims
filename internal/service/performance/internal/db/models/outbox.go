/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models

import (
	"time"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
)

// OutboxEntry holds one report pending delivery to its originating subscription.
type OutboxEntry struct {
	ID             uuid.UUID                       `db:"id"`
	SequenceID     int                             `db:"sequence_id"`
	SubscriptionID uuid.UUID                       `db:"subscription_id"`
	Report         pm.PerformanceMeasurementReport `db:"report"`
	CreatedAt      time.Time                       `db:"created_at"`
	ClaimedBy      *uuid.UUID                      `db:"claimed_by"`
	ClaimExpiresAt *time.Time                      `db:"claim_expires_at"`
}

func (OutboxEntry) TableName() string  { return "notification_outbox" }
func (OutboxEntry) PrimaryKey() string { return "id" }
func (OutboxEntry) OnConflict() string { return "" }
