/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

var nodeIdentity = []string{"cluster", "instance"}

var _ = Describe("Render", func() {
	It("renders the verified source filter declared for cpuUtilization", func() {
		c, err := pmdictionary.Load()
		Expect(err).ToNot(HaveOccurred())
		m, ok := c.ByName(pmdictionary.ClassClusterResource, "cpuUtilization")
		Expect(ok).To(BeTrue(), "the catalog ships cpuUtilization")

		q, err := Render(m, `cluster="spoke-1"`, Options{SourceBindings: map[string]SourceBinding{
			pmdictionary.ChannelMetricsList: {Matchers: map[string]string{"job": "node-exporter"}},
		}})
		Expect(err).ToNot(HaveOccurred())
		Expect(q).To(ContainSubstring(`cluster="spoke-1",job="node-exporter"`))
	})

	It("refuses a source-scoped recipe with no verified binding", func() {
		m := &pmdictionary.Recipe{
			Class:  pmdictionary.ClassNodeCluster,
			PromQL: `x{${scope}${sourceScope}}`,
			SourceScopeRequirement: &pmdictionary.SourceScopeRequirement{
				Channel: pmdictionary.ChannelMetricsList,
			},
		}
		_, err := Render(m, `cluster="a"`, Options{})
		Expect(err).To(MatchError(ErrUnresolvedSourceBinding))
	})
})

var _ = Describe("CheckIdentityAggregation", func() {
	DescribeTable("returns the identity labels the outermost aggregation drops",
		func(query string, want []string) {
			Expect(CheckIdentityAggregation(query, nodeIdentity)).To(Equal(want))
		},
		Entry("by keeps every identity label", `sum by (cluster, instance) (x)`, nil),
		Entry("by drops a missing identity label", `sum by (cluster) (x)`, []string{"instance"}),
		Entry("trailing by form", `sum(x) by (cluster)`, []string{"instance"}),
		Entry("without drops the listed identity label", `avg without (instance) (x)`, []string{"instance"}),
		Entry("without a non-identity label drops nothing", `max without (pod) (x)`, nil),
		Entry("no grouping drops every identity label", `count(x)`, []string{"cluster", "instance"}),
		Entry("empty entries in the grouping list are ignored", `sum by ( cluster , ) (x)`, []string{"instance"}),
		Entry("a binary operator around the aggregation", `100 * sum by (cluster) (x)`, nil),
		Entry("a trailing operand after the aggregation", `sum by (cluster) (x) + 1`, nil),
		Entry("a trailing operand after the by form", `sum(x) by (cluster) / 2`, nil),
		Entry("a non-aggregation function", `rate(x[5m])`, nil),
		Entry("a keyword prefix is not a grouping", `sum bygone (cluster) (x)`, nil),
		Entry("an unbalanced call", `sum by (cluster) (x`, nil),
		Entry("an unbalanced grouping", `sum by (cluster (x)`, nil),
		Entry("an unbalanced call before the by form", `sum(x by (cluster)`, nil),
	)
})

var _ = Describe("AggregateByIdentity", func() {
	It("wraps a query that drops an identity label, in sorted label order", func() {
		Expect(AggregateByIdentity(`sum by (cluster) (x)`, []string{"instance", "cluster"})).
			To(Equal(`sum by (cluster,instance) (sum by (cluster) (x))`))
	})

	It("leaves a query that keeps every identity label unchanged", func() {
		Expect(AggregateByIdentity(`sum by (cluster, instance) (x)`, nodeIdentity)).
			To(Equal(`sum by (cluster, instance) (x)`))
	})

	It("leaves a query unchanged when there are no identity labels", func() {
		Expect(AggregateByIdentity(`count(x)`, nil)).To(Equal(`count(x)`))
	})
})

var _ = Describe("SourceBinding.Selector", func() {
	It("renders nothing without matchers", func() {
		Expect(SourceBinding{}.Selector()).To(BeEmpty())
	})

	It("renders quoted matchers in key order", func() {
		b := SourceBinding{Matchers: map[string]string{"job": `node"exporter`, "endpoint": "https"}}
		Expect(b.Selector()).To(Equal(`,endpoint="https",job="node\"exporter"`))
	})
})

var _ = Describe("Duration", func() {
	DescribeTable("uses the largest whole unit",
		func(d time.Duration, want string) {
			Expect(Duration(d)).To(Equal(want))
		},
		Entry("hours", 2*time.Hour, "2h"),
		Entry("minutes", 90*time.Minute, "90m"),
		Entry("seconds", 30*time.Second, "30s"),
		Entry("milliseconds", 1500*time.Millisecond, "1500ms"),
		Entry("zero", time.Duration(0), "0ms"),
		Entry("negative", -time.Second, "-1000ms"),
	)
})
