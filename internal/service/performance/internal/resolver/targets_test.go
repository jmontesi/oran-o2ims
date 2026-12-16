/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"errors"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/types"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

var (
	tSpoke     = uuid.MustParse("10000000-0000-0000-0000-000000000001")
	tSpokeType = uuid.MustParse("10000000-0000-0000-0000-000000000002")
	tHub       = uuid.MustParse("10000000-0000-0000-0000-000000000003")
	tNode      = uuid.MustParse("20000000-0000-0000-0000-000000000001")
	tNodeType  = uuid.MustParse("20000000-0000-0000-0000-000000000002")
	tServer    = uuid.MustParse("30000000-0000-0000-0000-000000000001")
	tServerTyp = uuid.MustParse("30000000-0000-0000-0000-000000000002")
	tPool      = uuid.MustParse("40000000-0000-0000-0000-000000000001")
)

// uuidLister is an inventory with UUID identifiers: one spoke with one
// hardware-provisioned node, and the hub.
func uuidLister() *fakeLister {
	return &fakeLister{
		nodeClusters: []NodeCluster{
			{ID: tSpoke.String(), Name: "spoke-1", TypeID: tSpokeType.String(), ClusterResourceIDs: []string{tNode.String()}},
			{ID: tHub.String(), Name: "local-cluster", TypeID: tSpokeType.String(), Hub: true},
		},
		clusterResources: []ClusterResource{
			{ID: tNode.String(), Name: "node-1.example.com", TypeID: tNodeType.String(), ResourceID: tServer.String()},
		},
		pools: []ResourcePool{{ID: tPool.String()}},
		resources: map[string][]Resource{
			tPool.String(): {{ID: tServer.String(), TypeID: tServerTyp.String(), Name: "ns~bmh-1"}},
		},
	}
}

// poolFailLister lists the inventory but fails to list any pool's resources.
type poolFailLister struct {
	*fakeLister
	err error
}

func (p *poolFailLister) Resources(context.Context, string) ([]Resource, error) {
	return nil, p.err
}

func entryFor(class common.ObjectClass, identity ...string) pmdictionary.Entry {
	return pmdictionary.Entry{
		Definition: common.MeasurementDefinition{MeasureObjectClass: class},
		Mapping:    pmdictionary.Mapping{ResourceIdentityLabels: identity},
	}
}

var _ = Describe("TargetResolver", func() {
	var tr TargetResolver

	BeforeEach(func() {
		tr = TargetResolver{Resolver: newResolver(uuidLister())}
	})

	It("returns each NodeCluster but never the hub", func() {
		targets, err := tr.Resolve(context.Background(), nil, entryFor(common.OranO2ImsClusterNodeCluster, "cluster"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(Equal([]Target{{
			Object: pm.MeasuredResource{
				ObjectClass: common.OranO2ImsClusterNodeCluster, ObjectId: tSpoke, ObjectTypeId: tSpokeType,
			},
			CollectingCluster:    "spoke-1",
			ProvisionedClusterID: tSpoke,
			Matchers:             map[string]string{"cluster": "spoke-1"},
		}}))
	})

	DescribeTable("bounds a node target with the recipe's node label",
		func(label string) {
			criteria := &pm.ResourceScopeCriteria{ClusterResourceId: &tNode}
			targets, err := tr.Resolve(context.Background(), criteria,
				entryFor(common.OranO2ImsClusterClusterResource, "cluster", label))
			Expect(err).ToNot(HaveOccurred())
			Expect(targets).To(HaveLen(1))
			t := targets[0]
			Expect(t.Object.ObjectId).To(Equal(tNode))
			Expect(t.Object.ObjectTypeId).To(Equal(tNodeType))
			Expect(t.CollectingCluster).To(Equal("spoke-1"))
			Expect(t.ProvisionedClusterID).To(Equal(tSpoke))
			Expect(t.Matchers).To(Equal(map[string]string{"cluster": "spoke-1", label: "node-1.example.com"}))
			Expect(t.ClusterResourceID).To(HaveValue(Equal(tNode)))
			Expect(t.PhysicalResourceID).To(HaveValue(Equal(tServer)))
			Expect(t.BareMetalHost).To(BeNil())
		},
		Entry("node-exporter", "instance"),
		Entry("kube-state-metrics", "node"),
	)

	It("collects a physical server's series on the hub and records its hosting edges", func() {
		criteria := &pm.ResourceScopeCriteria{ResourcePoolId: &tPool}
		targets, err := tr.Resolve(context.Background(), criteria,
			entryFor(common.OranO2ImsResourceResource, "cluster"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(Equal([]Target{{
			Object: pm.MeasuredResource{
				ObjectClass: common.OranO2ImsResourceResource, ObjectId: tServer, ObjectTypeId: tServerTyp,
			},
			CollectingCluster:    "local-cluster",
			ProvisionedClusterID: tSpoke,
			Matchers:             map[string]string{"cluster": "local-cluster", "node_name": "ns~bmh-1"},
			ClusterResourceID:    &tNode,
			PhysicalResourceID:   &tServer,
			BareMetalHost:        &types.NamespacedName{Namespace: "ns", Name: "bmh-1"},
		}}))
	})

	It("leaves a physical server without a hosting cluster unprovisioned", func() {
		l := uuidLister()
		l.clusterResources = nil
		targets, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
			entryFor(common.OranO2ImsResourceResource, "cluster"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(HaveLen(1))
		Expect(targets[0].ProvisionedClusterID).To(Equal(uuid.Nil))
		Expect(targets[0].ClusterResourceID).To(BeNil())
		Expect(targets[0].CollectingCluster).To(Equal("local-cluster"))
	})

	It("narrows by the API criteria", func() {
		other := uuid.New()
		criteria := &pm.ResourceScopeCriteria{NodeClusterId: &other}
		targets, err := tr.Resolve(context.Background(), criteria, entryFor(common.OranO2ImsClusterNodeCluster, "cluster"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(BeEmpty())
	})

	It("returns no targets when the criteria name another objectClass", func() {
		class := common.OranO2ImsClusterNodeCluster
		targets, err := tr.Resolve(context.Background(), &pm.ResourceScopeCriteria{ObjectClass: &class},
			entryFor(common.OranO2ImsClusterClusterResource, "cluster", "instance"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(BeEmpty())
	})

	DescribeTable("leaves out a node that no spoke hosts",
		func(mutate func(*fakeLister)) {
			l := uuidLister()
			mutate(l)
			targets, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
				entryFor(common.OranO2ImsClusterClusterResource, "cluster", "instance"))
			Expect(err).ToNot(HaveOccurred())
			Expect(targets).To(BeEmpty())
		},
		Entry("no NodeCluster lists it", func(l *fakeLister) { l.nodeClusters[0].ClusterResourceIDs = nil }),
		Entry("it is a hub node", func(l *fakeLister) {
			l.nodeClusters[0].ClusterResourceIDs = nil
			l.nodeClusters[1].ClusterResourceIDs = []string{tNode.String()}
		}),
	)

	It("does not record the hub as a server's provisioned cluster", func() {
		l := uuidLister()
		l.nodeClusters[0].ClusterResourceIDs = nil
		l.nodeClusters[1].ClusterResourceIDs = []string{tNode.String()}
		targets, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
			entryFor(common.OranO2ImsResourceResource, "cluster"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(HaveLen(1))
		Expect(targets[0].ProvisionedClusterID).To(Equal(uuid.Nil))
		Expect(targets[0].ClusterResourceID).To(HaveValue(Equal(tNode)))
	})

	It("leaves out a server without a verified node_name", func() {
		l := uuidLister()
		l.resources[tPool.String()][0].Name = ""
		targets, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
			entryFor(common.OranO2ImsResourceResource, "cluster"))
		Expect(err).ToNot(HaveOccurred())
		Expect(targets).To(BeEmpty(), "a hub-only query would attribute every host")
	})

	It("rejects an unknown objectClass", func() {
		_, err := tr.Resolve(context.Background(), nil, entryFor("oran.o2ims.Unknown"))
		Expect(err).To(MatchError(ContainSubstring("unknown objectClass")))
	})

	DescribeTable("fails on an inventory identifier that is not a UUID",
		func(mutate func(*fakeLister), field string) {
			l := uuidLister()
			mutate(l)
			_, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
				entryFor(common.OranO2ImsClusterClusterResource, "cluster", "instance"))
			Expect(err).To(MatchError(ContainSubstring(field)))
		},
		Entry("object ID", func(l *fakeLister) {
			l.clusterResources[0].ID = "cr-1"
			l.nodeClusters[0].ClusterResourceIDs = []string{"cr-1"}
		}, "objectId"),
		Entry("object type ID", func(l *fakeLister) { l.clusterResources[0].TypeID = "x" }, "objectTypeId"),
		Entry("provisioned cluster ID", func(l *fakeLister) { l.nodeClusters[0].ID = "x" }, "nodeClusterId"),
		Entry("hosting resource ID", func(l *fakeLister) { l.clusterResources[0].ResourceID = "x" }, "resourceId"),
	)

	It("fails on a hosting ClusterResource ID that is not a UUID", func() {
		l := uuidLister()
		l.clusterResources[0].ID = "cr-1"
		l.nodeClusters[0].ClusterResourceIDs = []string{"cr-1"}
		_, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
			entryFor(common.OranO2ImsResourceResource, "cluster"))
		Expect(err).To(MatchError(ContainSubstring("clusterResourceId")))
	})

	It("fails when a pool's resources cannot be listed", func() {
		boom := errors.New("pool down")
		l := &poolFailLister{fakeLister: uuidLister(), err: boom}
		_, err := TargetResolver{Resolver: &Resolver{Lister: l, BareMetalHosts: DescriptionBareMetalHosts{}}}.Resolve(
			context.Background(), nil, entryFor(common.OranO2ImsResourceResource, "cluster"))
		Expect(err).To(MatchError(boom))
		Expect(err).To(MatchError(ContainSubstring("list resources for pool")))
	})

	It("fails when the inventory cannot be listed", func() {
		boom := errors.New("inventory down")
		l := uuidLister()
		l.err = boom
		_, err := TargetResolver{Resolver: newResolver(l)}.Resolve(context.Background(), nil,
			entryFor(common.OranO2ImsClusterNodeCluster, "cluster"))
		Expect(err).To(MatchError(boom))
	})
})

var _ = DescribeTable("bareMetalHost",
	func(nodeName string, want *types.NamespacedName) {
		Expect(bareMetalHost(nodeName)).To(Equal(want))
	},
	Entry("namespace~name", "ns~bmh", &types.NamespacedName{Namespace: "ns", Name: "bmh"}),
	Entry("no separator", "bmh", nil),
	Entry("empty namespace", "~bmh", nil),
	Entry("empty name", "ns~", nil),
)
