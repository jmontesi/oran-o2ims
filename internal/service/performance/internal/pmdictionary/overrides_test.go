/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"encoding/json"
	"testing/fstest"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = ginkgo.Describe("Overrides", func() {
	ginkgo.It("loads the embedded override set", func() {
		overrides, err := DefaultOverrides()
		Expect(err).ToNot(HaveOccurred())
		Expect(overrides).ToNot(BeEmpty())
	})

	ginkgo.It("applies a sumBy and a disable to the embedded catalog", func() {
		c, err := Load()
		Expect(err).ToNot(HaveOccurred())

		sumBy, ok := c.ByName(ClassNodeCluster, "clusterCpuCapacityCores")
		Expect(ok).To(BeTrue())
		Expect(sumBy.SumBy).To(Equal([]string{"cluster"}))

		disabled, ok := c.ByName(ClassClusterResource, "legacyAllocatableCpuCores")
		Expect(ok).To(BeTrue())
		Expect(disabled.Disabled).ToNot(BeEmpty())
	})

	ginkgo.It("corrects the embedded catalog's identity, dimension and source scope gaps", func() {
		c, err := Load()
		Expect(err).ToNot(HaveOccurred())

		cpu, ok := c.ByName(ClassClusterResource, "machine_cpu_cores")
		Expect(ok).To(BeTrue())
		Expect(cpu.IdentityLabels).To(ContainElement("instance"), "the node identity is restored")

		drive, ok := c.ByName(ClassResource, "baremetal_drive_status")
		Expect(ok).To(BeTrue())
		Expect(drive.DimensionLabels).To(ContainElement("sensor_id"), "per-drive dimensions are restored")

		util, ok := c.ByName(ClassClusterResource, "cpuUtilization")
		Expect(ok).To(BeTrue())
		Expect(util.SourceScopeRequirement).ToNot(BeNil())
		Expect(util.SourceScopeRequirement.Channel).To(Equal(ChannelMetricsList))
	})

	ginkgo.It("gives the kubelet node recipes the labels that tell their series apart", func() {
		c, err := Load()
		Expect(err).ToNot(HaveOccurred())

		for _, name := range []string{"kubelet_volume_stats_available_bytes", "kubelet_volume_stats_capacity_bytes"} {
			m, ok := c.ByName(ClassClusterResource, name)
			Expect(ok).To(BeTrue())
			Expect(m.IdentityLabels).To(ContainElement("node"), "%s needs the node identity", name)
			Expect(m.DimensionLabels).To(ContainElements("namespace", "persistentvolumeclaim"),
				"%s needs the volume identity as dimensions", name)
		}

		ops, ok := c.ByName(ClassClusterResource, "kubelet_runtime_operations_duration_seconds_sum")
		Expect(ok).To(BeTrue())
		Expect(ops.IdentityLabels).To(ContainElement("node"))
		Expect(ops.DimensionLabels).To(ContainElement("operation_type"))
	})

	ginkgo.DescribeTable("rejects an invalid override",
		func(o Override) {
			_, err := Parse(overrideDoc(o))
			Expect(err).To(HaveOccurred())
		},
		ginkgo.Entry("missing class", Override{Name: "x", Disable: "d", Evidence: "e"}),
		ginkgo.Entry("both sumBy and disable", Override{Class: ClassNodeCluster, Name: "x", SumBy: []string{"cluster"}, Disable: "d", Reason: "r", Evidence: "e"}),
		ginkgo.Entry("missing evidence", Override{Class: ClassNodeCluster, Name: "x", Disable: "d"}),
		ginkgo.Entry("no action", Override{Class: ClassNodeCluster, Name: "x", Reason: "r", Evidence: "e"}),
		ginkgo.Entry("sumBy without reason", Override{Class: ClassNodeCluster, Name: "x", SumBy: []string{"cluster"}, Evidence: "e"}),
		ginkgo.Entry("identity label without reason", Override{Class: ClassNodeCluster, Name: "x", AddIdentityLabels: []string{"instance"}, Evidence: "e"}),
		ginkgo.Entry("empty identity label", Override{Class: ClassNodeCluster, Name: "x", AddIdentityLabels: []string{""}, Reason: "r", Evidence: "e"}),
		ginkgo.Entry("empty dimension label", Override{Class: ClassNodeCluster, Name: "x", AddDimensionLabels: []string{""}, Reason: "r", Evidence: "e"}),
	)

	ginkgo.It("rejects an override for a mapping the catalog lacks", func() {
		c := smallCatalog()
		err := Apply(c, []Override{{Class: ClassNodeCluster, Name: "missing", Disable: "d", Evidence: "e"}})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("no such mapping"))
	})

	ginkgo.It("rejects a sumBy label that is not an identity label", func() {
		c := smallCatalog()
		err := Apply(c, []Override{{Class: ClassNodeCluster, Name: "m", SumBy: []string{"node"}, Reason: "r", Evidence: "e"}})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("not an identity label"))
	})

	ginkgo.It("adds identity and dimension labels", func() {
		c := smallCatalog()
		err := Apply(c, []Override{{
			Class: ClassNodeCluster, Name: "m", AddIdentityLabels: []string{"instance"},
			AddDimensionLabels: []string{"device"}, Reason: "r", Evidence: "e",
		}})
		Expect(err).ToNot(HaveOccurred())
		m, ok := c.ByName(ClassNodeCluster, "m")
		Expect(ok).To(BeTrue())
		Expect(m.IdentityLabels).To(Equal([]string{"cluster", "instance"}))
		Expect(m.DimensionLabels).To(Equal([]string{"device"}))
	})

	ginkgo.It("rejects an additive override for a label the mapping already declares", func() {
		c := smallCatalog()
		err := Apply(c, []Override{{Class: ClassNodeCluster, Name: "m", AddIdentityLabels: []string{"cluster"}, Reason: "r", Evidence: "e"}})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("already declares identity label"))
	})

	ginkgo.It("rejects a source scope override when the mapping already declares one", func() {
		c := smallCatalog()
		err := Apply(c, []Override{{Class: ClassNodeCluster, Name: "m", RequireSourceScope: ChannelMetricsList, Reason: "r", Evidence: "e"}})
		Expect(err).ToNot(HaveOccurred(), "a mapping without a requirement accepts one")
		err = Apply(c, []Override{{Class: ClassNodeCluster, Name: "m", RequireSourceScope: ChannelMetricsList, Reason: "r", Evidence: "e"}})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("already declares a sourceScopeRequirement"))
	})
})

func overrideDoc(o Override) []byte {
	b, err := json.Marshal(map[string]any{"overrides": []Override{o}})
	Expect(err).ToNot(HaveOccurred())
	return b
}

func smallCatalog() *Store {
	fsys := fstest.MapFS{
		"prometheus-mappings.json": {Data: []byte(`{"mappings":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"` + ClassNodeCluster + `","resourceIdentityLabels":["cluster"],"promql":"x"}]}`)},
		"cluster-resource.json":    {Data: []byte(`{"performanceMeasureDefinitions":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"` + ClassNodeCluster + `"}]}`)},
		"node-cluster.json":        {Data: []byte(`{"performanceMeasureDefinitions":[]}`)},
		"physical-server.json":     {Data: []byte(`{"performanceMeasureDefinitions":[]}`)},
	}
	c, err := LoadFS(fsys)
	Expect(err).ToNot(HaveOccurred())
	return c
}
