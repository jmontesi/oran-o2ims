/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"context"
	"errors"
	"fmt"
	"testing/fstest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

const (
	queryD1 = `sum(up{cluster="cluster-a"})`
	queryD2 = `node_metric{cluster="cluster-a"}`
	queryD3 = `baremetal_metric{cluster="local-cluster",node_name="ns~bmh-a1"}`

	bodyD1 = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"cluster-a"},"value":[1796072400,"4"]}]}}`
	bodyD2 = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"cluster-a","node":"node-a1"},"value":[1796072400,"1"]}]}}`
	bodyD3 = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"local-cluster","node_name":"ns~bmh-a1"},"value":[1796072400,"1"]}]}}`
)

type fakeLister struct{}

func (fakeLister) NodeClusters(context.Context) ([]resolver.NodeCluster, error) {
	return []resolver.NodeCluster{
		{ID: "nc-1", Name: "cluster-a", TypeID: "nct-1", ClusterResourceIDs: []string{"cr-1", "cr-2"}},
		{ID: "nc-hub", Name: "local-cluster", TypeID: "nct-hub", Hub: true},
	}, nil
}

func (fakeLister) ClusterResources(context.Context) ([]resolver.ClusterResource, error) {
	return []resolver.ClusterResource{
		{ID: "cr-1", Name: "node-a1.example.com", TypeID: "crt-1", ResourceID: "res-1"},
	}, nil
}

func (fakeLister) ResourcePools(context.Context) ([]resolver.ResourcePool, error) {
	return []resolver.ResourcePool{{ID: "11111111-1111-1111-1111-111111111111"}}, nil
}

func (fakeLister) Resources(context.Context, string) ([]resolver.Resource, error) {
	return []resolver.Resource{{ID: "res-1", TypeID: "rt-1", Name: "ns~bmh-a1"}}, nil
}

func testCatalog() *pmdictionary.Store {
	fsys := fstest.MapFS{
		"prometheus-mappings.json": {Data: []byte(`{"mappings":[
			{"performanceMeasureDefinitionId":"d1","measurementName":"ncMetric","measureObjectClass":"` + pmdictionary.ClassNodeCluster + `","resourceIdentityLabels":["cluster"],"promql":"sum(up{${scope}})"},
			{"performanceMeasureDefinitionId":"d2","measurementName":"crMetric","measureObjectClass":"` + pmdictionary.ClassClusterResource + `","resourceIdentityLabels":["cluster","node"],"promql":"node_metric{${scope}}"},
			{"performanceMeasureDefinitionId":"d3","measurementName":"resMetric","measureObjectClass":"` + pmdictionary.ClassResource + `","resourceIdentityLabels":["cluster"],"promql":"baremetal_metric{${scope}}"}
		]}`)},
		"node-cluster.json": {Data: []byte(`{"performanceMeasureDefinitions":[
			{"performanceMeasureDefinitionId":"d1","measurementName":"ncMetric","measureObjectClass":"` + pmdictionary.ClassNodeCluster + `","measurementUnit":"cores","description":"d1"}]}`)},
		"cluster-resource.json": {Data: []byte(`{"performanceMeasureDefinitions":[
			{"performanceMeasureDefinitionId":"d2","measurementName":"crMetric","measureObjectClass":"` + pmdictionary.ClassClusterResource + `","measurementUnit":"count","description":"d2"}]}`)},
		"physical-server.json": {Data: []byte(`{"performanceMeasureDefinitions":[
			{"performanceMeasureDefinitionId":"d3","measurementName":"resMetric","measureObjectClass":"` + pmdictionary.ClassResource + `","measurementUnit":"boolean","description":"d3"}]}`)},
	}
	c, err := pmdictionary.LoadFS(fsys)
	Expect(err).ToNot(HaveOccurred())
	return c
}

func testEngine(fixture thanos.Fixture) *Engine {
	r := &resolver.Resolver{Lister: fakeLister{}, BareMetalHosts: resolver.DescriptionBareMetalHosts{}, TTL: time.Minute}
	return &Engine{
		Catalog:  testCatalog(),
		Querier:  fixture,
		Resolver: r,
		Render:   resolver.Options{SourceBindings: resolver.LegacyCollectorBindings()},
	}
}

func nodeClusterRequest(defs ...string) Request {
	return Request{
		JobID:         "job-1",
		DefinitionIDs: defs,
		Criteria:      resolver.ScopeCriteria{ObjectClass: pmdictionary.ClassNodeCluster, NodeClusterID: "nc-1"},
		At:            time.Unix(1796072400, 0),
	}
}

func resourceRequest(defs ...string) Request {
	return Request{
		JobID:         "job-1",
		DefinitionIDs: defs,
		Criteria:      resolver.ScopeCriteria{ObjectClass: pmdictionary.ClassResource, ResourceID: "res-1"},
		At:            time.Unix(1796072400, 0),
	}
}

var _ = Describe("Engine", func() {
	It("evaluates a NodeCluster measure to a record with status RUNNING", func() {
		res, err := testEngine(thanos.Fixture{queryD1: []byte(bodyD1)}).Evaluate(context.Background(), nodeClusterRequest("d1"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusRunning))
		Expect(res.Rejections).To(BeEmpty())
		Expect(res.Records).To(HaveLen(1))
		rec := res.Records[0]
		Expect(rec.ObjectClass).To(Equal(pmdictionary.ClassNodeCluster))
		Expect(rec.ObjectID).To(Equal("nc-1"))
		Expect(rec.ObjectTypeID).To(Equal("nct-1"))
		Expect(rec.DefinitionID).To(Equal("d1"))
		Expect(rec.Value).To(Equal(4.0))
	})

	It("marks DEGRADED when one definition rejects but others produce records", func() {
		e := testEngine(thanos.Fixture{queryD1: []byte(bodyD1), queryD2: []byte(bodyD2)})
		res, err := e.Evaluate(context.Background(), nodeClusterRequest("d1", "d2", "d3"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusDegraded))
		Expect(res.Records).To(HaveLen(2))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeEmptyScope)))
	})

	It("stays RUNNING when the only rejection is a disabled mapping", func() {
		e := testEngine(thanos.Fixture{queryD1: []byte(bodyD1)})
		d2, ok := e.Catalog.ByID("d2")
		Expect(ok).To(BeTrue())
		d2.Disabled = "disabled in this test"

		res, err := e.Evaluate(context.Background(), nodeClusterRequest("d1", "d2"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusRunning))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeDisabled)))
	})

	It("reports a disabled mapping before scope checks that would misclassify it", func() {
		e := testEngine(thanos.Fixture{})
		d3, ok := e.Catalog.ByID("d3")
		Expect(ok).To(BeTrue())
		d3.Disabled = "disabled in this test"

		// A NodeCluster scope has no physical servers. Without the disabled
		// check the resource-class recipe would fail scope matching as
		// EMPTY_SCOPE and fail the job.
		res, err := e.Evaluate(context.Background(), nodeClusterRequest("d3"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusDegraded))
		Expect(res.Rejections).To(HaveLen(1))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeDisabled)))
	})

	It("evaluates a physical-server measure through the Resource scope", func() {
		res, err := testEngine(thanos.Fixture{queryD3: []byte(bodyD3)}).Evaluate(context.Background(), resourceRequest("d3"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusRunning))
		Expect(res.Records).To(HaveLen(1))
		Expect(res.Records[0].ObjectClass).To(Equal(pmdictionary.ClassResource))
		Expect(res.Records[0].ObjectID).To(Equal("res-1"))
	})

	It("reports FAILED for an unknown definition", func() {
		res, err := testEngine(thanos.Fixture{}).Evaluate(context.Background(), nodeClusterRequest("nope"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusFailed))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeUnknownDefinition)))
	})

	It("reports FAILED when the query fails", func() {
		res, err := testEngine(thanos.Fixture{}).Evaluate(context.Background(), nodeClusterRequest("d1"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusFailed))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeQueryFailed)))
	})

	It("reports FAILED when no data is available", func() {
		empty := []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`)
		res, err := testEngine(thanos.Fixture{queryD1: empty}).Evaluate(context.Background(), nodeClusterRequest("d1"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusFailed), "no data at all is FAILED per proposal 5.6")
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeDataUnavailable)))
	})

	It("rejects conflicting duplicate series as ambiguous", func() {
		ambiguous := []byte(`{"status":"success","data":{"resultType":"vector","result":[
			{"metric":{"cluster":"cluster-a"},"value":[1796072400,"1"]},
			{"metric":{"cluster":"cluster-a"},"value":[1796072400,"2"]}]}}`)
		res, err := testEngine(thanos.Fixture{queryD1: ambiguous}).Evaluate(context.Background(), nodeClusterRequest("d1"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusDegraded))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeAmbiguousSeries)))
	})

	It("drops a series that resolves to no object and reports it", func() {
		unknown := []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"unknown"},"value":[1796072400,"1"]}]}}`)
		res, err := testEngine(thanos.Fixture{queryD1: unknown}).Evaluate(context.Background(), nodeClusterRequest("d1"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusFailed), "nothing could be attributed, so no data was produced")
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeNoSeriesResolved)))
		Expect(res.Diagnostics).To(ContainElement(HaveField("Code", DiagUnresolvedIdentity)))
	})

	It("sets isSuspect for an out-of-range value", func() {
		outOfRange := []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"local-cluster","node_name":"ns~bmh-a1"},"value":[1796072400,"2"]}]}}`)
		res, err := testEngine(thanos.Fixture{queryD3: outOfRange}).Evaluate(context.Background(), resourceRequest("d3"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Records).To(HaveLen(1))
		Expect(res.Records[0].IsSuspect).To(BeTrue())
		Expect(res.Diagnostics).To(ContainElement(HaveField("Code", DiagOutOfRange)))
	})

	It("drops a series whose clusterID names a different cluster", func() {
		body := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"cluster-a","clusterID":"nc-other"},"value":[1796072400,"4"]}]}}`
		res, err := testEngine(thanos.Fixture{queryD1: []byte(body)}).Evaluate(context.Background(), nodeClusterRequest("d1"))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Records).To(BeEmpty())
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeNoSeriesResolved)))
		Expect(res.Diagnostics).To(ContainElement(HaveField("Code", DiagUnresolvedIdentity)))
	})

	It("reports FAILED when the scope resolves to nothing", func() {
		req := nodeClusterRequest("d1")
		req.Criteria.NodeClusterID = "missing"
		res, err := testEngine(thanos.Fixture{queryD1: []byte(bodyD1)}).Evaluate(context.Background(), req)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Status).To(Equal(StatusFailed))
		Expect(res.Rejections).To(ContainElement(HaveField("Code", CodeEmptyScope)))
	})
})

var _ = Describe("Engine validation", func() {
	DescribeTable("returns ErrIncompleteEngine for a missing dependency",
		func(unset func(*Engine), field string) {
			e := testEngine(thanos.Fixture{})
			unset(e)
			_, err := e.Evaluate(context.Background(), nodeClusterRequest("d1"))
			Expect(err).To(MatchError(ErrIncompleteEngine))
			Expect(err).To(MatchError(ContainSubstring(field)))
		},
		Entry("no catalog", func(e *Engine) { e.Catalog = nil }, "Catalog"),
		Entry("no querier", func(e *Engine) { e.Querier = nil }, "Querier"),
		Entry("no resolver", func(e *Engine) { e.Resolver = nil }, "Resolver"),
	)
})

var _ = Describe("checkInputSkew", func() {
	base := time.Unix(1796072400, 0)
	multi := &pmdictionary.Recipe{SourceMetrics: []string{"a", "b"}}
	at := func(offsets ...time.Duration) []Series {
		series := make([]Series, 0, len(offsets))
		for _, o := range offsets {
			series = append(series, Series{Timestamp: base.Add(o)})
		}
		return series
	}

	It("ignores a single-source recipe", func() {
		_, flagged := checkInputSkew(&pmdictionary.Recipe{SourceMetrics: []string{"a"}}, at(0, time.Hour), time.Minute)
		Expect(flagged).To(BeFalse())
	})

	It("ignores a single series", func() {
		_, flagged := checkInputSkew(multi, at(0), time.Minute)
		Expect(flagged).To(BeFalse())
	})

	It("accepts a spread within the tolerance", func() {
		_, flagged := checkInputSkew(multi, at(time.Minute, 0, 2*time.Minute), 2*time.Minute)
		Expect(flagged).To(BeFalse())
	})

	It("flags a spread over the tolerance, whatever the series order", func() {
		msg, flagged := checkInputSkew(multi, at(3*time.Minute, 0, 10*time.Minute, time.Minute), 5*time.Minute)
		Expect(flagged).To(BeTrue())
		Expect(msg).To(Equal("source samples span 10m0s, over the 5m0s tolerance"))
	})
})

var _ = Describe("renderCode", func() {
	DescribeTable("classifies a render error",
		func(err error, want Code) {
			Expect(renderCode(fmt.Errorf("render m: %w", err))).To(Equal(want))
		},
		Entry("disabled by an override", resolver.ErrDisabled, CodeDisabled),
		Entry("no verified source binding", resolver.ErrUnresolvedSourceBinding, CodeUnresolvedSourceBinding),
		Entry("empty scope", resolver.ErrEmptyScope, CodeEmptyScope),
		Entry("unsupported translation", resolver.ErrUnsupported, CodeUnsupported),
		Entry("any other error", errors.New("boom"), CodeUnsupported),
	)
})
