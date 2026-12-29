/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package models_test

import (
	"testing"

	. "github.com/onsi/gomega"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

func TestOutboxEntryDatabaseMapping(t *testing.T) {
	g := NewWithT(t)
	entry := models.OutboxEntry{}

	g.Expect(entry.TableName()).To(Equal("notification_outbox"))
	g.Expect(entry.PrimaryKey()).To(Equal("id"))
	g.Expect(entry.OnConflict()).To(BeEmpty())
	g.Expect(svcutils.GetAllDBTagsFromStruct(entry)).To(Equal(svcutils.DBTag{
		"ID": "id", "SequenceID": "sequence_id", "SubscriptionID": "subscription_id",
		"Report": "report", "CreatedAt": "created_at",
		"ClaimedBy": "claimed_by", "ClaimExpiresAt": "claim_expires_at",
	}))
}
