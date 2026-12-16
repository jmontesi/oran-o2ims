/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanosmock

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestThanosMock(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Performance Thanos Mock Suite")
}
