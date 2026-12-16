/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"net/http"
	"net/http/httptest"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	clusterserverapi "github.com/openshift-kni/oran-o2ims/internal/service/common/clients/clusterserver/generated"
	resourceserverapi "github.com/openshift-kni/oran-o2ims/internal/service/common/clients/resourceserver/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

const (
	ncID     = "11111111-1111-1111-1111-111111111111"
	hubID    = "99999999-9999-9999-9999-999999999999"
	ncTypeID = "22222222-2222-2222-2222-222222222222"
	crID     = "33333333-3333-3333-3333-333333333333"
	crTypeID = "44444444-4444-4444-4444-444444444444"
	crBareID = "55555555-5555-5555-5555-555555555555"
	poolID   = "66666666-6666-6666-6666-666666666666"
	resID    = "77777777-7777-7777-7777-777777777777"
	resType  = "88888888-8888-8888-8888-888888888888"

	nodeClustersPath     = "/O2ims_infrastructureCluster/v1/nodeClusters"
	clusterResourcesPath = "/O2ims_infrastructureCluster/v1/clusterResources"
	resourcePoolsPath    = "/O2ims_infrastructureInventory/v2/resourcePools"
	resourcesPath        = resourcePoolsPath + "/" + poolID + "/resources"
)

var inventoryBodies = map[string]string{
	nodeClustersPath: `[{"nodeClusterId":"` + ncID + `","name":"spoke-1","nodeClusterTypeId":"` + ncTypeID +
		`","clusterResourceIds":["` + crID + `","` + crBareID + `"],"extensions":{"model":"managed-cluster"}},
		{"nodeClusterId":"` + hubID + `","name":"local-cluster","nodeClusterTypeId":"` + ncTypeID +
		`","clusterResourceIds":[],"extensions":{"model":"hub-cluster"}}]`,
	clusterResourcesPath: `[
		{"clusterResourceId":"` + crID + `","name":"node-1.example.com","clusterResourceTypeId":"` + crTypeID + `","resourceId":"` + resID + `"},
		{"clusterResourceId":"` + crBareID + `","name":"node-2.example.com","clusterResourceTypeId":"` + crTypeID + `"}]`,
	resourcePoolsPath: `[{"resourcePoolId":"` + poolID + `"}]`,
	resourcesPath:     `[{"resourceId":"` + resID + `","resourceTypeId":"` + resType + `","description":"ns~bmh-1"}]`,
}

// newClientLister serves bodies by path; any other path returns status.
func newClientLister(bodies map[string]string, status int) *ClientLister {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := bodies[r.URL.Path]
		if !ok {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	DeferCleanup(srv.Close)
	cc, err := clusterserverapi.NewClientWithResponses(srv.URL)
	Expect(err).ToNot(HaveOccurred())
	rc, err := resourceserverapi.NewClientWithResponses(srv.URL)
	Expect(err).ToNot(HaveOccurred())
	return &ClientLister{ClusterClient: cc, ResourceClient: rc}
}

var _ = Describe("ClientLister", func() {
	ctx := context.Background()

	It("maps the cluster server's NodeClusters and ClusterResources", func() {
		l := newClientLister(inventoryBodies, http.StatusNotFound)

		ncs, err := l.NodeClusters(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(ncs).To(Equal([]NodeCluster{
			{ID: ncID, Name: "spoke-1", TypeID: ncTypeID, ClusterResourceIDs: []string{crID, crBareID}},
			{ID: hubID, Name: "local-cluster", TypeID: ncTypeID, ClusterResourceIDs: []string{}, Hub: true},
		}))

		crs, err := l.ClusterResources(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(crs).To(Equal([]ClusterResource{
			{ID: crID, Name: "node-1.example.com", TypeID: crTypeID, ResourceID: resID},
			{ID: crBareID, Name: "node-2.example.com", TypeID: crTypeID},
		}), "a node without a hardware link must have no ResourceID, not the nil UUID")
	})

	It("maps the resource server's pools and resources", func() {
		l := newClientLister(inventoryBodies, http.StatusNotFound)

		pools, err := l.ResourcePools(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(pools).To(Equal([]ResourcePool{{ID: poolID}}))

		res, err := l.Resources(ctx, poolID)
		Expect(err).ToNot(HaveOccurred())
		Expect(res).To(Equal([]Resource{{ID: resID, TypeID: resType, Name: "ns~bmh-1"}}))
	})

	It("rejects a resource pool ID that is not a UUID without calling the server", func() {
		l := newClientLister(nil, http.StatusInternalServerError)
		_, err := l.Resources(ctx, "not-a-uuid")
		Expect(err).To(MatchError(ContainSubstring(`parse resource pool id "not-a-uuid"`)))
	})

	DescribeTable("reports the HTTP status when the server does not return a list",
		func(call func(*ClientLister) error, want string) {
			err := call(newClientLister(nil, http.StatusServiceUnavailable))
			Expect(err).To(MatchError(want))
		},
		Entry("node clusters", func(l *ClientLister) error { _, err := l.NodeClusters(ctx); return err },
			"get node clusters: status 503"),
		Entry("cluster resources", func(l *ClientLister) error { _, err := l.ClusterResources(ctx); return err },
			"get cluster resources: status 503"),
		Entry("resource pools", func(l *ClientLister) error { _, err := l.ResourcePools(ctx); return err },
			"get resource pools: status 503"),
		Entry("resources", func(l *ClientLister) error { _, err := l.Resources(ctx, poolID); return err },
			"get resources for pool "+poolID+": status 503"),
	)

	It("wraps a transport error", func() {
		cc, err := clusterserverapi.NewClientWithResponses("http://127.0.0.1:1")
		Expect(err).ToNot(HaveOccurred())
		_, err = (&ClientLister{ClusterClient: cc}).NodeClusters(ctx)
		Expect(err).To(MatchError(ContainSubstring("get node clusters:")))
	})

	It("reports status 0 when there is no HTTP response", func() {
		Expect(statusCode(nil)).To(Equal(0))
	})
})

const (
	nodeClusterTypesPath     = "/O2ims_infrastructureCluster/v1/nodeClusterTypes"
	clusterResourceTypesPath = "/O2ims_infrastructureCluster/v1/clusterResourceTypes"
	resourceTypesPath        = "/O2ims_infrastructureInventory/v2/resourceTypes"
)

var typeBodies = map[string]string{
	nodeClusterTypesPath:     `[{"nodeClusterTypeId":"` + ncTypeID + `","name":"sno"}]`,
	clusterResourceTypesPath: `[{"clusterResourceTypeId":"` + crTypeID + `","name":"node"}]`,
	resourceTypesPath:        `[{"resourceTypeId":"` + resType + `","description":"server"}]`,
}

// newClientTypeLister serves the inventory type lists; any other path returns
// NotFound.
func newClientTypeLister() *ClientTypeLister {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := typeBodies[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	DeferCleanup(srv.Close)
	cc, err := clusterserverapi.NewClientWithResponses(srv.URL)
	Expect(err).ToNot(HaveOccurred())
	rc, err := resourceserverapi.NewClientWithResponses(srv.URL)
	Expect(err).ToNot(HaveOccurred())
	return &ClientTypeLister{ClusterClient: cc, ResourceClient: rc}
}

var _ = Describe("ClientTypeLister", func() {
	ctx := context.Background()

	It("lists each layer's inventory types", func() {
		types, err := newClientTypeLister().ObjectTypes(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(types).To(ConsistOf(
			pmdictionary.ObjectType{Class: pmdictionary.ClassNodeCluster, TypeID: uuid.MustParse(ncTypeID)},
			pmdictionary.ObjectType{Class: pmdictionary.ClassClusterResource, TypeID: uuid.MustParse(crTypeID)},
			pmdictionary.ObjectType{Class: pmdictionary.ClassResource, TypeID: uuid.MustParse(resType)},
		))
	})

	DescribeTable("reports the HTTP status for a type list that fails",
		func(call func(*ClientTypeLister) error, want string) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusServiceUnavailable)
			}))
			DeferCleanup(srv.Close)
			cc, err := clusterserverapi.NewClientWithResponses(srv.URL)
			Expect(err).ToNot(HaveOccurred())
			rc, err := resourceserverapi.NewClientWithResponses(srv.URL)
			Expect(err).ToNot(HaveOccurred())
			err = call(&ClientTypeLister{ClusterClient: cc, ResourceClient: rc})
			Expect(err).To(MatchError(want))
		},
		Entry("node cluster types", func(l *ClientTypeLister) error { _, err := l.ObjectTypes(ctx); return err },
			"get node cluster types: status 503"),
	)
})
