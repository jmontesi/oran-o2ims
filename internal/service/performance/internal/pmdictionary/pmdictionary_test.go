/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"testing/fstest"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const (
	knownClusterResourceID = "f221528e-e68c-51ae-8d7d-ae7968aae6f1" // allocatableCpuCores
	knownInstanceMappingID = "57cff7ea-b0db-5e6c-beaf-8e15efc87d73" // ALERTS (node-cluster sample)
)

var _ = ginkgo.Describe("Embedded catalog", func() {
	var catalog *Store

	ginkgo.BeforeEach(func() {
		var err error
		catalog, err = Load()
		Expect(err).ToNot(HaveOccurred())
	})

	ginkgo.It("loads every mapping and definition", func() {
		Expect(catalog.Mappings).ToNot(BeEmpty())
		Expect(catalog.Definitions).ToNot(BeEmpty())
		Expect(catalog.Dictionaries).To(HaveLen(3))

		// Every mapping has a definition, enforced by the loader.
		for _, m := range catalog.Mappings {
			Expect(catalog.Definitions).To(HaveKey(m.DefinitionID))
		}
	})

	ginkgo.It("exposes the three fully qualified measure object classes", func() {
		Expect(catalog.Classes()).To(ConsistOf(
			ClassNodeCluster, ClassClusterResource, ClassResource,
		))
	})

	ginkgo.It("finds a mapping by definition ID and by class/name", func() {
		byID, ok := catalog.ByID(knownClusterResourceID)
		Expect(ok).To(BeTrue())
		Expect(byID.Class).To(Equal(ClassClusterResource))
		Expect(byID.Name).To(Equal("allocatableCpuCores"))

		byName, ok := catalog.ByName(ClassClusterResource, "allocatableCpuCores")
		Expect(ok).To(BeTrue())
		Expect(byName.DefinitionID).To(Equal(knownClusterResourceID))

		_, ok = catalog.ByName(ClassNodeCluster, "doesNotExist")
		Expect(ok).To(BeFalse())

		Expect(catalog.Unit(byID)).ToNot(BeEmpty())
	})

	ginkgo.It("reports the node identity label per mapping", func() {
		byID, ok := catalog.ByID(knownClusterResourceID)
		Expect(ok).To(BeTrue())
		Expect(byID.NodeLabel()).To(Equal("node"))
		Expect(NodeLabel([]string{"cluster"})).To(BeEmpty(), "a cluster-level recipe has no node label")
		Expect(NodeLabel([]string{"cluster", "instance"})).To(Equal("instance"))

		byInstance, ok := catalog.ByID(knownInstanceMappingID)
		Expect(ok).To(BeTrue())
		Expect(byInstance.IdentityLabels).To(ContainElement("cluster"))
	})

	ginkgo.It("builds a deterministic dictionary with all entries mapped", func() {
		d := Build(catalog)
		Expect(d.Classes).To(HaveLen(3))
		Expect(d.Unmapped).To(BeEmpty())
		for _, class := range d.Classes {
			Expect(class.Entries).ToNot(BeEmpty())
		}
		// Classes sorted by name.
		Expect(d.Classes[0].Class).To(Equal(ClassClusterResource))
		Expect(d.Classes[1].Class).To(Equal(ClassNodeCluster))
		Expect(d.Classes[2].Class).To(Equal(ClassResource))
	})
})

var _ = ginkgo.Describe("LoadFS", func() {
	base := func(mappings, clusterDefs string) fstest.MapFS {
		return fstest.MapFS{
			"prometheus-mappings.json": {Data: []byte(mappings)},
			"cluster-resource.json":    {Data: []byte(clusterDefs)},
			"node-cluster.json":        {Data: []byte(`{"performanceMeasureDefinitions":[]}`)},
			"physical-server.json":     {Data: []byte(`{"performanceMeasureDefinitions":[]}`)},
		}
	}

	ginkgo.It("loads a minimal catalog", func() {
		fsys := base(
			`{"mappings":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`","promql":"x"}]}`,
			`{"status":"VALIDATED","performanceMeasureDefinitions":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`"}]}`,
		)
		c, err := LoadFS(fsys)
		Expect(err).ToNot(HaveOccurred())
		Expect(c.Mappings).To(HaveLen(1))
		Expect(c.Definitions).To(HaveKey("d1"))
		Expect(c.Definitions["d1"].Status).To(Equal("VALIDATED"))
	})

	ginkgo.It("rejects a mapping whose definition is missing", func() {
		fsys := base(
			`{"mappings":[{"performanceMeasureDefinitionId":"d2","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`","promql":"x"}]}`,
			`{"performanceMeasureDefinitions":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`"}]}`,
		)
		_, err := LoadFS(fsys)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("has no definition"))
	})

	ginkgo.It("rejects duplicate mappings", func() {
		fsys := base(
			`{"mappings":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`","promql":"x"},{"performanceMeasureDefinitionId":"d1","measurementName":"n","measureObjectClass":"`+ClassClusterResource+`","promql":"y"}]}`,
			`{"performanceMeasureDefinitions":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`"}]}`,
		)
		_, err := LoadFS(fsys)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("duplicate mapping"))
	})

	withTierZero := func(tier0 string) fstest.MapFS {
		fsys := base(
			`{"mappings":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`","promql":"x"}]}`,
			`{"performanceMeasureDefinitions":[{"performanceMeasureDefinitionId":"d1","measurementName":"m","measureObjectClass":"`+ClassClusterResource+`"}]}`,
		)
		fsys[tierZeroFile] = &fstest.MapFile{Data: []byte(tier0)}
		return fsys
	}

	ginkgo.It("loads the tier-0 group by class", func() {
		c, err := LoadFS(withTierZero(`{"measurementGroup":"tier0","jobs":[{"measureObjectClass":"` + ClassClusterResource + `","measurementNames":["m"]}]}`))
		Expect(err).ToNot(HaveOccurred())
		group, ok := c.Group(TierZeroGroup)
		Expect(ok).To(BeTrue())
		Expect(group[ClassClusterResource]).To(HaveLen(1))
		Expect(group[ClassClusterResource][0].Name).To(Equal("m"))
	})

	ginkgo.It("loads a catalog without tier-0 data", func() {
		c, err := LoadFS(base(`{"mappings":[]}`, `{"performanceMeasureDefinitions":[]}`))
		Expect(err).ToNot(HaveOccurred())
		_, ok := c.Group(TierZeroGroup)
		Expect(ok).To(BeFalse())
	})

	ginkgo.DescribeTable("rejects invalid tier-0 data",
		func(tier0, want string) {
			_, err := LoadFS(withTierZero(tier0))
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		ginkgo.Entry("malformed JSON", `{"jobs":`, "parse "+tierZeroFile),
		ginkgo.Entry("no group name", `{"jobs":[]}`, "measurementGroup is empty"),
		ginkgo.Entry("unknown measurement", `{"measurementGroup":"tier0","jobs":[{"measureObjectClass":"`+ClassClusterResource+`","measurementNames":["nope"]}]}`,
			"no mapping "+ClassClusterResource+"/nope"),
		ginkgo.Entry("measurement of another class", `{"measurementGroup":"tier0","jobs":[{"measureObjectClass":"`+ClassNodeCluster+`","measurementNames":["m"]}]}`,
			"no mapping "+ClassNodeCluster+"/m"),
	)

	ginkgo.It("rejects a missing definition file", func() {
		fsys := fstest.MapFS{
			"prometheus-mappings.json": {Data: []byte(`{"mappings":[]}`)},
		}
		_, err := LoadFS(fsys)
		Expect(err).To(HaveOccurred())
	})
})
