/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package listener

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	. "github.com/onsi/gomega"
)

func TestRegisterListenerKeepsLegacyDefaults(t *testing.T) {
	g := NewWithT(t)
	manager := NewListenerManager(nil)
	handler := func(context.Context, *pgconn.Notification) error { return nil }
	catchUp := func(context.Context) error { return nil }

	manager.RegisterListener("legacy", handler, catchUp, time.Minute)

	config := manager.channels["legacy"]
	g.Expect(config.Handler).ToNot(BeNil())
	g.Expect(config.CatchUpFunc).ToNot(BeNil())
	g.Expect(config.CatchUpInterval).To(Equal(time.Minute))
	g.Expect(config.CatchUpOnConnect).To(BeFalse())
}

func TestCatchUpOnConnectRunsOnlyWhenEnabledAndConfigured(t *testing.T) {
	g := NewWithT(t)
	calls := 0
	catchUp := func(context.Context) error {
		calls++
		return nil
	}

	// The legacy default leaves CatchUpOnConnect false.
	runCatchUpOnConnect(t.Context(), "disabled", ChannelConfig{CatchUpFunc: catchUp})
	g.Expect(calls).To(BeZero())

	// Enabling the flag without a catch-up function is a no-op.
	runCatchUpOnConnect(t.Context(), "missing-func", ChannelConfig{CatchUpOnConnect: true})
	g.Expect(calls).To(BeZero())

	runCatchUpOnConnect(t.Context(), "enabled", ChannelConfig{
		CatchUpFunc:      catchUp,
		CatchUpOnConnect: true,
	})
	g.Expect(calls).To(Equal(1))
}

func TestRegisterListenerWithConfig(t *testing.T) {
	g := NewWithT(t)
	manager := NewListenerManager(nil)
	handler := func(context.Context, *pgconn.Notification) error { return nil }
	catchUp := func(context.Context) error { return nil }

	manager.RegisterListenerWithConfig("performance", ChannelConfig{
		Handler:          handler,
		CatchUpFunc:      catchUp,
		CatchUpInterval:  2 * time.Minute,
		CatchUpOnConnect: true,
	})

	config := manager.channels["performance"]
	g.Expect(config.Handler).ToNot(BeNil())
	g.Expect(config.CatchUpFunc).ToNot(BeNil())
	g.Expect(config.CatchUpInterval).To(Equal(2 * time.Minute))
	g.Expect(config.CatchUpOnConnect).To(BeTrue())
}
