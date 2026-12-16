/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"errors"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

type fakeLister struct {
	nodeClusters     []NodeCluster
	clusterResources []ClusterResource
	pools            []ResourcePool
	resources        map[string][]Resource
	err              error
}

func (f *fakeLister) NodeClusters(context.Context) ([]NodeCluster, error) {
	return f.nodeClusters, f.err
}

func (f *fakeLister) ClusterResources(context.Context) ([]ClusterResource, error) {
	return f.clusterResources, f.err
}

func (f *fakeLister) ResourcePools(context.Context) ([]ResourcePool, error) {
	return f.pools, f.err
}

func (f *fakeLister) Resources(_ context.Context, poolID string) ([]Resource, error) {
	return f.resources[poolID], f.err
}

func sampleLister() *fakeLister {
	return &fakeLister{
		nodeClusters: []NodeCluster{
			{ID: "nc-1", Name: "cluster-a", TypeID: "nct-1", ClusterResourceIDs: []string{"cr-1", "cr-2"}},
			{ID: "nc-hub", Name: "local-cluster", TypeID: "nct-hub", Hub: true},
		},
		clusterResources: []ClusterResource{
			{ID: "cr-1", Name: "node-a1.example.com", TypeID: "crt-1", ResourceID: "res-1"},
			{ID: "cr-2", Name: "node-a2.example.com", TypeID: "crt-1", ResourceID: "res-2"},
		},
		pools: []ResourcePool{{ID: "11111111-1111-1111-1111-111111111111"}},
		resources: map[string][]Resource{
			"11111111-1111-1111-1111-111111111111": {
				{ID: "res-1", TypeID: "rt-1", Name: "ns~bmh-a1"},
				{ID: "res-2", TypeID: "rt-1", Name: "ns~bmh-a2"},
			},
		},
	}
}

func newResolver(l *fakeLister) *Resolver {
	return &Resolver{Lister: l, BareMetalHosts: DescriptionBareMetalHosts{}, TTL: time.Minute}
}

var _ = Describe("MatchAny", func() {
	It("uses an exact match for one value", func() {
		Expect(MatchAny("cluster", []string{"a"})).To(Equal(`cluster="a"`))
	})

	It("uses an anchored alternation for several values, escaping them", func() {
		Expect(MatchAny("cluster", []string{"a.b", "c"})).To(Equal(`cluster=~"a\\.b|c"`))
	})

	It("quotes backslashes, quotes and newlines", func() {
		Expect(Quote("a\"b\\c\nd")).To(Equal(`"a\"b\\c\nd"`))
	})
})

var _ = Describe("ParseScopeCriteria", func() {
	It("reads the FQN and UUID filters", func() {
		c, err := ParseScopeCriteria(map[string]string{
			KeyObjectClass:           pmdictionary.ClassClusterResource,
			KeyClusterResourceID:     "cr-1",
			KeyClusterResourceTypeID: "crt-1",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(c.ObjectClass).To(Equal(pmdictionary.ClassClusterResource))
		Expect(c.ClusterResourceID).To(Equal("cr-1"))
		Expect(c.ClusterResourceTypeID).To(Equal("crt-1"))
	})

	It("rejects an unknown objectClass", func() {
		_, err := ParseScopeCriteria(map[string]string{KeyObjectClass: "NodeCluster"})
		Expect(err).To(HaveOccurred())
	})

	It("rejects an unknown key", func() {
		_, err := ParseScopeCriteria(map[string]string{
			KeyObjectClass: pmdictionary.ClassNodeCluster,
			"bogus":        "x",
		})
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("Scope.Matchers", func() {
	nodeMapping := &pmdictionary.Recipe{Class: pmdictionary.ClassClusterResource, IdentityLabels: []string{"cluster", "node"}}
	resourceMapping := &pmdictionary.Recipe{Class: pmdictionary.ClassResource, IdentityLabels: []string{"cluster"}}

	It("requires a cluster", func() {
		_, err := (Scope{}).Matchers(nodeMapping)
		Expect(errors.Is(err, ErrEmptyScope)).To(BeTrue())
	})

	It("matches the mapping's node identity label", func() {
		s := Scope{Clusters: []string{"a"}, Nodes: map[string][]string{"node": {"n1"}}}
		m, err := s.Matchers(nodeMapping)
		Expect(err).ToNot(HaveOccurred())
		Expect(m).To(Equal(`cluster="a",node="n1"`))
	})

	It("matches the instance label with the FQDN value", func() {
		instanceMapping := &pmdictionary.Recipe{Class: pmdictionary.ClassClusterResource, IdentityLabels: []string{"cluster", "instance"}}
		s := Scope{Clusters: []string{"a"}, Nodes: map[string][]string{"instance": {"node-a1.example.com"}}}
		m, err := s.Matchers(instanceMapping)
		Expect(err).ToNot(HaveOccurred())
		Expect(m).To(Equal(`cluster="a",instance="node-a1.example.com"`))
	})

	It("does not use one label's node values for another", func() {
		s := Scope{Clusters: []string{"a"}, Nodes: map[string][]string{"instance": {"node-a1.example.com"}}}
		m, err := s.Matchers(nodeMapping)
		Expect(err).ToNot(HaveOccurred())
		Expect(m).To(Equal(`cluster="a"`))
	})

	It("ignores nodes for a cluster-level mapping", func() {
		s := Scope{Clusters: []string{"a"}, Nodes: map[string][]string{"node": {"n1"}}}
		m, err := (&Scope{Clusters: s.Clusters}).Matchers(nodeMapping)
		Expect(err).ToNot(HaveOccurred())
		Expect(m).To(Equal(`cluster="a"`))
	})

	It("adds node_name matchers for a physical-server mapping", func() {
		s := Scope{Clusters: []string{"a"}, Servers: []string{"ns~bmh-1", "ns~bmh-2"}}
		m, err := s.Matchers(resourceMapping)
		Expect(err).ToNot(HaveOccurred())
		Expect(m).To(Equal(`cluster="a",node_name=~"ns~bmh-1|ns~bmh-2"`))
	})

	It("refuses a physical-server query with no verified server identity", func() {
		_, err := (&Scope{Clusters: []string{"a"}}).Matchers(resourceMapping)
		Expect(errors.Is(err, ErrEmptyScope)).To(BeTrue())
	})
})

type recordingBareMetalHosts struct{ ids []string }

func (r *recordingBareMetalHosts) NodeName(id, description string) (string, bool) {
	r.ids = append(r.ids, id)
	return description, description != ""
}

var _ = Describe("BareMetalHostLookup", func() {
	It("resolves a physical server from its description by default", func() {
		name, ok := DescriptionBareMetalHosts{}.NodeName("res-1", "ns~bmh-a1")
		Expect(ok).To(BeTrue())
		Expect(name).To(Equal("ns~bmh-a1"))

		_, ok = DescriptionBareMetalHosts{}.NodeName("res-1", "")
		Expect(ok).To(BeFalse(), "an absent description cannot name a server")
	})

	It("passes the resource ID so a hub-backed lookup can disambiguate hosts", func() {
		rec := &recordingBareMetalHosts{}
		r := &Resolver{Lister: sampleLister(), BareMetalHosts: rec, TTL: time.Minute}

		_, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassResource, ResourceID: "res-1",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(rec.ids).To(ContainElement("res-1"))

		obj, ok, err := r.ResolveIdentity(context.Background(), pmdictionary.ClassResource,
			map[string]string{pmdictionary.PhysicalServerIdentityLabel: "ns~bmh-a1"})
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(obj.ObjectID).To(Equal("res-1"))
	})
})

var _ = Describe("Resolver forward resolution", func() {
	It("resolves a NodeCluster scope to its cluster name", func() {
		r := newResolver(sampleLister())
		scope, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassNodeCluster, NodeClusterID: "nc-1",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Clusters).To(Equal([]string{"cluster-a"}))
		Expect(scope.Nodes).To(BeEmpty())
	})

	It("resolves a ClusterResource scope to cluster and node", func() {
		r := newResolver(sampleLister())
		scope, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassClusterResource, ClusterResourceID: "cr-1",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Clusters).To(Equal([]string{"cluster-a"}))
		Expect(scope.Nodes["instance"]).To(Equal([]string{"node-a1.example.com"}))
		Expect(scope.Nodes["node"]).To(Equal([]string{"node-a1", "node-a1.example.com"}))
	})

	It("resolves a Resource scope to the hub cluster and node_name", func() {
		r := newResolver(sampleLister())
		scope, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassResource, ResourceID: "res-1",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Clusters).To(Equal([]string{"local-cluster"}), "Ironic series are collected on the hub")
		Expect(scope.Servers).To(Equal([]string{"ns~bmh-a1"}))
	})

	It("filters ClusterResource members by their hosting NodeCluster", func() {
		l := sampleLister()
		l.nodeClusters = append(l.nodeClusters,
			NodeCluster{ID: "nc-2", Name: "cluster-b", TypeID: "nct-2", ClusterResourceIDs: []string{"cr-3"}})
		l.clusterResources = append(l.clusterResources,
			ClusterResource{ID: "cr-3", Name: "node-b1.example.com", TypeID: "crt-2", ResourceID: "res-3"})
		r := newResolver(l)

		scope, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassClusterResource, NodeClusterID: "nc-2",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Clusters).To(Equal([]string{"cluster-b"}))
		Expect(scope.Nodes["instance"]).To(Equal([]string{"node-b1.example.com"}))

		byType, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassClusterResource, NodeClusterTypeID: "nct-2",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(byType.Nodes["instance"]).To(Equal([]string{"node-b1.example.com"}))

		unfiltered, err := r.Resolve(context.Background(), ScopeCriteria{ObjectClass: pmdictionary.ClassClusterResource})
		Expect(err).ToNot(HaveOccurred())
		Expect(unfiltered.Nodes["instance"]).To(ConsistOf(
			"node-a1.example.com", "node-a2.example.com", "node-b1.example.com"))
	})

	It("returns an empty scope, not an error, when nothing matches", func() {
		r := newResolver(sampleLister())
		scope, err := r.Resolve(context.Background(), ScopeCriteria{
			ObjectClass: pmdictionary.ClassNodeCluster, NodeClusterID: "does-not-exist",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Empty()).To(BeTrue())
	})

	It("fails when an inventory list fails", func() {
		boom := errors.New("inventory down")
		l := sampleLister()
		l.err = boom
		_, err := newResolver(l).Resolve(context.Background(), ScopeCriteria{ObjectClass: pmdictionary.ClassNodeCluster})
		Expect(err).To(MatchError(boom))
		Expect(err).To(MatchError(ContainSubstring("list ")))
	})

	It("never scopes the hub as a NodeCluster", func() {
		scope, err := newResolver(sampleLister()).Resolve(context.Background(), ScopeCriteria{ObjectClass: pmdictionary.ClassNodeCluster})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Clusters).To(Equal([]string{"cluster-a"}))
	})

	It("resolves no physical-server scope without a hub", func() {
		l := sampleLister()
		l.nodeClusters = l.nodeClusters[:1]
		scope, err := newResolver(l).Resolve(context.Background(), ScopeCriteria{ObjectClass: pmdictionary.ClassResource})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Empty()).To(BeTrue())
	})

	It("reuses cached lists within the TTL", func() {
		l := sampleLister()
		r := newResolver(l)
		_, err := r.Resolve(context.Background(), ScopeCriteria{ObjectClass: pmdictionary.ClassNodeCluster})
		Expect(err).ToNot(HaveOccurred())
		l.nodeClusters = nil // would drop the cluster if refetched
		scope, err := r.Resolve(context.Background(), ScopeCriteria{ObjectClass: pmdictionary.ClassNodeCluster})
		Expect(err).ToNot(HaveOccurred())
		Expect(scope.Clusters).To(Equal([]string{"cluster-a"}))
	})
})

var _ = Describe("Resolver identity resolution", func() {
	It("maps a cluster identity to its NodeCluster", func() {
		r := newResolver(sampleLister())
		obj, ok, err := r.ResolveIdentity(context.Background(), pmdictionary.ClassNodeCluster, map[string]string{"cluster": "cluster-a"})
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(obj).To(Equal(OwningObject{ObjectClass: pmdictionary.ClassNodeCluster, ObjectID: "nc-1", ObjectTypeID: "nct-1"}))
	})

	It("maps a node identity to its ClusterResource", func() {
		r := newResolver(sampleLister())
		obj, ok, err := r.ResolveIdentity(context.Background(), pmdictionary.ClassClusterResource, map[string]string{
			"cluster": "cluster-a", "instance": "node-a2.example.com",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(obj.ObjectID).To(Equal("cr-2"))
	})

	It("maps a short node name to the FQDN-named ClusterResource", func() {
		r := newResolver(sampleLister())
		obj, ok, err := r.ResolveIdentity(context.Background(), pmdictionary.ClassClusterResource, map[string]string{
			"cluster": "cluster-a", "node": "node-a2",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(obj.ObjectID).To(Equal("cr-2"))
	})

	It("maps a node_name identity to its inventory Resource", func() {
		r := newResolver(sampleLister())
		obj, ok, err := r.ResolveIdentity(context.Background(), pmdictionary.ClassResource, map[string]string{
			"cluster": "cluster-a", pmdictionary.PhysicalServerIdentityLabel: "ns~bmh-a2",
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeTrue())
		Expect(obj).To(Equal(OwningObject{ObjectClass: pmdictionary.ClassResource, ObjectID: "res-2", ObjectTypeID: "rt-1"}))
	})

	It("reports no match when the identity is unknown", func() {
		r := newResolver(sampleLister())
		_, ok, err := r.ResolveIdentity(context.Background(), pmdictionary.ClassNodeCluster, map[string]string{"cluster": "nope"})
		Expect(err).ToNot(HaveOccurred())
		Expect(ok).To(BeFalse())
	})

	DescribeTable("cross-checks the name join against a clusterID label",
		func(class string, identity map[string]string, wantOK bool) {
			_, ok, err := newResolver(sampleLister()).ResolveIdentity(context.Background(), class, identity)
			Expect(err).ToNot(HaveOccurred())
			Expect(ok).To(Equal(wantOK))
		},
		Entry("matching clusterID on a cluster series", pmdictionary.ClassNodeCluster,
			map[string]string{"cluster": "cluster-a", ClusterIDLabel: "nc-1"}, true),
		Entry("conflicting clusterID on a cluster series", pmdictionary.ClassNodeCluster,
			map[string]string{"cluster": "cluster-a", ClusterIDLabel: "nc-other"}, false),
		Entry("matching clusterID on a node series", pmdictionary.ClassClusterResource,
			map[string]string{"cluster": "cluster-a", "instance": "node-a2.example.com", ClusterIDLabel: "nc-1"}, true),
		Entry("conflicting clusterID on a node series", pmdictionary.ClassClusterResource,
			map[string]string{"cluster": "cluster-a", "instance": "node-a2.example.com", ClusterIDLabel: "nc-other"}, false),
		Entry("no clusterID joins by name alone", pmdictionary.ClassClusterResource,
			map[string]string{"cluster": "cluster-a", "instance": "node-a2.example.com"}, true),
	)
})

var _ = Describe("Render", func() {
	matchers := `cluster="cluster-a"`
	opts := Options{SourceBindings: LegacyCollectorBindings()}

	It("fills the scope, counter window and source scope", func() {
		m := &pmdictionary.Recipe{
			PromQL:         `rate(x{${scope}${sourceScope}}[${counterWindow}])`,
			IdentityLabels: []string{"cluster"},
		}
		q, err := Render(m, matchers, opts)
		Expect(err).ToNot(HaveOccurred())
		Expect(q).To(Equal(`rate(x{cluster="cluster-a"}[15m])`))
	})

	It("rejects a mapping that needs an unverified source binding", func() {
		m := &pmdictionary.Recipe{
			PromQL:                 `x{${scope}${sourceScope}}`,
			SourceScopeRequirement: &pmdictionary.SourceScopeRequirement{Channel: "uwl_metrics_list.yaml"},
		}
		_, err := Render(m, matchers, opts)
		Expect(errors.Is(err, ErrUnresolvedSourceBinding)).To(BeTrue())
	})

	It("rejects a leftover template variable", func() {
		m := &pmdictionary.Recipe{PromQL: `x{${scope}}[${step}]`}
		_, err := Render(m, matchers, opts)
		Expect(errors.Is(err, ErrUnsupported)).To(BeTrue())
	})

	It("rejects a disabled mapping", func() {
		m := &pmdictionary.Recipe{PromQL: `x{${scope}}`, Disabled: "no data"}
		_, err := Render(m, matchers, opts)
		Expect(errors.Is(err, ErrDisabled)).To(BeTrue())
	})

	It("applies a SumBy override", func() {
		m := &pmdictionary.Recipe{PromQL: `x{${scope}}`, IdentityLabels: []string{"cluster"}, SumBy: []string{"cluster"}}
		q, err := Render(m, matchers, opts)
		Expect(err).ToNot(HaveOccurred())
		Expect(q).To(Equal(`sum by (cluster) (x{cluster="cluster-a"})`))
	})

	It("wraps an aggregation that drops the identity when asked", func() {
		opts := Options{SourceBindings: LegacyCollectorBindings(), AggregateByIdentity: true}
		m := &pmdictionary.Recipe{PromQL: `sum(rate(x{${scope}}[5m]))`, IdentityLabels: []string{"cluster"}}
		q, err := Render(m, matchers, opts)
		Expect(err).ToNot(HaveOccurred())
		Expect(q).To(Equal(`sum by (cluster) (sum(rate(x{cluster="cluster-a"}[5m])))`))
	})

	It("formats PromQL durations with the largest whole unit", func() {
		Expect(Duration(15 * time.Minute)).To(Equal("15m"))
		Expect(Duration(2 * time.Hour)).To(Equal("2h"))
		Expect(Duration(90 * time.Second)).To(Equal("90s"))
		Expect(Duration(1500 * time.Millisecond)).To(Equal("1500ms"))
	})

})
