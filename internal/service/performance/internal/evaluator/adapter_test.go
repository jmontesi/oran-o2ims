/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

var (
	ncDef  = uuid.MustParse("00000000-0000-0000-0000-0000000000a1")
	crDef  = uuid.MustParse("00000000-0000-0000-0000-0000000000a2")
	resDef = uuid.MustParse("00000000-0000-0000-0000-0000000000a3")

	spokeID = uuid.MustParse("00000000-0000-0000-0000-00000000c001")
)

const (
	rangeNC  = `sum(up{cluster="spoke-1"})`
	rangeCR  = `node_mem{cluster="spoke-1",node="n1",job="uwl"}`
	rangeRes = `baremetal_temp{cluster="local-cluster",node_name="ns~bmh"}`
)

type rangeCall struct {
	query      string
	start, end time.Time
	step       time.Duration
}

type fakeRange struct {
	mu      sync.Mutex
	results map[string]thanos.RangeResult
	errs    map[string]error
	calls   []rangeCall
}

func (f *fakeRange) QueryRange(ctx context.Context, query string, start, end time.Time, step time.Duration) (thanos.RangeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, rangeCall{query, start, end, step})
	if err := ctx.Err(); err != nil {
		return thanos.RangeResult{}, fmt.Errorf("fake range query: %w", err)
	}
	if err := f.errs[query]; err != nil {
		return thanos.RangeResult{}, err
	}
	r, ok := f.results[query]
	if !ok {
		return thanos.RangeResult{}, fmt.Errorf("unexpected query %s", query)
	}
	return r, nil
}

func rangeCatalog() *pmdictionary.Store {
	mapping := func(id uuid.UUID, name, class, identity, promql, extra string) string {
		return fmt.Sprintf(`{"performanceMeasureDefinitionId":%q,"measurementName":%q,"measureObjectClass":%q,"resourceIdentityLabels":%s,"promql":%q%s}`,
			id, name, class, identity, promql, extra)
	}
	def := func(id uuid.UUID, name, class, unit string) string {
		return fmt.Sprintf(`{"performanceMeasureDefinitionId":%q,"measurementName":%q,"measureObjectClass":%q,"measurementUnit":%q}`, id, name, class, unit)
	}
	fsys := fstest.MapFS{
		"prometheus-mappings.json": {Data: []byte(`{"mappings":[` +
			mapping(ncDef, "ncCpu", pmdictionary.ClassNodeCluster, `["cluster"]`, "sum(up{${scope}})", "") + "," +
			mapping(crDef, "crMem", pmdictionary.ClassClusterResource, `["cluster","node"]`, "node_mem{${scope}${sourceScope}}",
				`,"sourceScopeRequirement":{"channel":"`+pmdictionary.ChannelUWLMetricsList+`"}`) + "," +
			mapping(resDef, "bmTemp", pmdictionary.ClassResource, `["cluster"]`, "baremetal_temp{${scope}}", "") +
			`]}`)},
		"node-cluster.json":     {Data: []byte(`{"performanceMeasureDefinitions":[` + def(ncDef, "ncCpu", pmdictionary.ClassNodeCluster, "cores") + `]}`)},
		"cluster-resource.json": {Data: []byte(`{"performanceMeasureDefinitions":[` + def(crDef, "crMem", pmdictionary.ClassClusterResource, "percent") + `]}`)},
		"physical-server.json":  {Data: []byte(`{"performanceMeasureDefinitions":[` + def(resDef, "bmTemp", pmdictionary.ClassResource, "celsius") + `]}`)},
	}
	c, err := pmdictionary.LoadFS(fsys)
	Expect(err).ToNot(HaveOccurred())
	return c
}

func target(class, collecting string, matchers map[string]string) resolver.Target {
	return resolver.Target{
		Object: pm.MeasuredResource{
			ObjectClass:  pm.ObjectClass(class),
			ObjectId:     uuid.NewSHA1(uuid.Nil, []byte(class)),
			ObjectTypeId: uuid.NewSHA1(uuid.Nil, []byte(class+"-type")),
		},
		CollectingCluster:    collecting,
		ProvisionedClusterID: spokeID,
		Matchers:             matchers,
	}
}

// matrix returns one series with a point every 300s from 1000s.
func matrix(labels map[string]string, values ...float64) thanos.Matrix {
	m := thanos.Matrix{Labels: labels}
	for i, v := range values {
		m.Points = append(m.Points, thanos.Sample{Labels: labels, Value: v, Timestamp: time.Unix(1000+int64(i)*300, 0)})
	}
	return m
}

var _ = Describe("RangeEvaluator", func() {
	var (
		ctx      context.Context
		querier  *fakeRange
		ev       *RangeEvaluator
		window   thanos.Window
		ncTarget resolver.Target
		crTarget resolver.Target
		resTgt   resolver.Target
		start    time.Time
		end      time.Time
	)

	entry := func(id uuid.UUID) pmdictionary.Entry {
		return pmdictionary.Entry{Definition: common.MeasurementDefinition{PerformanceMeasureDefinitionId: id}}
	}
	bind := func(cluster string, matchers map[string]string) []pmdictionary.SourceBinding {
		return []pmdictionary.SourceBinding{{CollectingCluster: cluster, Matchers: matchers, ValidFrom: start, ValidUntil: &end}}
	}
	ncQuery := func() thanos.Query {
		return thanos.Query{Target: ncTarget, Entry: entry(ncDef), Bindings: bind("spoke-1", map[string]string{})}
	}
	reasons := func(r thanos.Result) []string {
		out := make([]string, len(r.Unavailable))
		for i, m := range r.Unavailable {
			out[i] = m.Reason
		}
		return out
	}

	BeforeEach(func() {
		ctx = context.Background()
		start, end = time.Unix(1000, 0), time.Unix(1600, 0)
		window = thanos.Window{Start: start, End: end, Step: 5 * time.Minute, IntervalFloor: 5 * time.Minute}
		ncTarget = target(pmdictionary.ClassNodeCluster, "spoke-1", map[string]string{"cluster": "spoke-1"})
		crTarget = target(pmdictionary.ClassClusterResource, "spoke-1", map[string]string{"cluster": "spoke-1", "node": "n1"})
		resTgt = target(pmdictionary.ClassResource, "local-cluster",
			map[string]string{"cluster": "local-cluster", pmdictionary.PhysicalServerIdentityLabel: "ns~bmh"})
		querier = &fakeRange{results: map[string]thanos.RangeResult{
			rangeNC: {Series: []thanos.Matrix{matrix(map[string]string{"cluster": "spoke-1", ClusterIDLabel: spokeID.String()}, 4, 5, 6)}},
		}}
		ev = &RangeEvaluator{Catalog: rangeCatalog(), Querier: querier}
	})

	It("evaluates each step of the window for the target", func() {
		res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Health).To(Equal(thanos.Running))
		Expect(res.Unavailable).To(BeEmpty())
		Expect(res.Samples).To(HaveLen(3))
		for i, s := range res.Samples {
			Expect(s.Object).To(Equal(ncTarget.Object))
			Expect(s.DefinitionID).To(Equal(ncDef))
			Expect(s.EvaluationTime).To(Equal(time.Unix(1000+int64(i)*300, 0)))
			Expect(s.Value).To(Equal(float64(4 + i)))
			Expect(s.IsSuspect).To(BeFalse())
		}
		Expect(querier.calls).To(Equal([]rangeCall{{rangeNC, start, end, 5 * time.Minute}}))
	})

	It("issues no request for an empty query set", func() {
		res, err := ev.Evaluate(ctx, nil, window)
		Expect(err).ToNot(HaveOccurred())
		Expect(res).To(Equal(thanos.Result{Health: thanos.Running}))
		Expect(querier.calls).To(BeEmpty())
	})

	DescribeTable("rejects an incomplete evaluator",
		func(mutate func(*RangeEvaluator), field string) {
			mutate(ev)
			_, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).To(MatchError(ErrIncompleteEngine))
			Expect(err.Error()).To(ContainSubstring(field))
		},
		Entry("no catalog", func(e *RangeEvaluator) { e.Catalog = nil }, "Catalog"),
		Entry("no querier", func(e *RangeEvaluator) { e.Querier = nil }, "Querier"),
	)

	DescribeTable("rejects an invalid window",
		func(mutate func(*thanos.Window)) {
			mutate(&window)
			_, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).To(MatchError(ErrInvalidWindow))
			Expect(querier.calls).To(BeEmpty())
		},
		Entry("end before start", func(w *thanos.Window) { w.End = w.Start.Add(-time.Second) }),
		Entry("no step and no floor", func(w *thanos.Window) { w.Step, w.IntervalFloor = 0, 0 }),
	)

	It("clamps the step to ACM's interval floor and reports degraded coverage", func() {
		window.Step = time.Minute
		res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
		Expect(err).ToNot(HaveOccurred())
		Expect(querier.calls[0].step).To(Equal(5 * time.Minute))
		Expect(res.Samples).To(HaveLen(3))
		Expect(res.Health).To(Equal(thanos.Degraded))
	})

	It("uses the floor as the step when the window has none", func() {
		window.Step = 0
		_, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
		Expect(err).ToNot(HaveOccurred())
		Expect(querier.calls[0].step).To(Equal(5 * time.Minute))
	})

	Describe("source bindings", func() {
		It("records missing coverage without a query when there is no binding", func() {
			q := ncQuery()
			q.Bindings = nil
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(BeEmpty())
			Expect(res.Unavailable).To(Equal([]thanos.Missing{{Object: ncTarget.Object, DefinitionID: &ncDef, Reason: string(CodeDataUnavailable)}}))
			Expect(res.Health).To(Equal(thanos.Failed), "no data at all is FAILED, not partial")
		})

		It("clips the query to the binding's validity", func() {
			q := ncQuery()
			from, until := start.Add(5*time.Minute), end.Add(time.Hour)
			q.Bindings[0].ValidFrom, q.Bindings[0].ValidUntil = from, &until
			_, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(Equal([]rangeCall{{rangeNC, from, end, 5 * time.Minute}}))
		})

		It("queries a binding with no end through the window end", func() {
			q := ncQuery()
			q.Bindings[0].ValidUntil = nil
			_, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls[0].end).To(Equal(end))
		})

		DescribeTable("skips a binding that does not cover the target's window",
			func(mutate func(*pmdictionary.SourceBinding)) {
				q := ncQuery()
				mutate(&q.Bindings[0])
				res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
				Expect(err).ToNot(HaveOccurred())
				Expect(querier.calls).To(BeEmpty())
				Expect(reasons(res)).To(Equal([]string{string(CodeDataUnavailable)}))
			},
			Entry("another collecting cluster", func(b *pmdictionary.SourceBinding) { b.CollectingCluster = "spoke-2" }),
			Entry("valid only after the window", func(b *pmdictionary.SourceBinding) { b.ValidFrom = end.Add(time.Second) }),
		)

		It("renders verified source matchers into the recipe's source scope", func() {
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl"}, 40, 150),
			}}
			q := thanos.Query{Target: crTarget, Entry: entry(crDef), Bindings: bind("spoke-1", map[string]string{"job": "uwl"})}
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls[0].query).To(Equal(rangeCR))
			Expect(res.Samples).To(HaveLen(2))
			Expect(res.Samples[0].IsSuspect).To(BeFalse())
			Expect(res.Samples[1].IsSuspect).To(BeTrue(), "150 is outside the percent range")
		})

		It("narrows the scope with binding matchers when the recipe has no source requirement", func() {
			q := ncQuery()
			q.Bindings[0].Matchers = map[string]string{"job": "federate"}
			querier.results[`sum(up{cluster="spoke-1",job="federate"})`] = querier.results[rangeNC]
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(3))
		})

		It("evaluates each binding separately", func() {
			q := ncQuery()
			mid := start.Add(5 * time.Minute)
			q.Bindings = []pmdictionary.SourceBinding{
				{CollectingCluster: "spoke-1", ValidFrom: start, ValidUntil: &mid},
				{CollectingCluster: "spoke-1", ValidFrom: mid.Add(time.Second)},
			}
			_, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(HaveLen(2))
			Expect(querier.calls[0].end).To(Equal(mid))
			Expect(querier.calls[1].start).To(Equal(mid.Add(time.Second)))
		})
	})

	Describe("unavailable coverage and health", func() {
		It("fails when Thanos cannot be queried", func() {
			querier.errs = map[string]error{rangeNC: errors.New("thanos down")}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(reasons(res)).To(Equal([]string{string(CodeQueryFailed)}))
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("degrades when one target has data and another's query fails", func() {
			querier.errs = map[string]error{rangeRes: errors.New("thanos down")}
			res, err := ev.Evaluate(ctx, []thanos.Query{
				ncQuery(),
				{Target: resTgt, Entry: entry(resDef), Bindings: bind("local-cluster", map[string]string{})},
			}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(3))
			Expect(res.Unavailable).To(HaveLen(1))
			Expect(res.Unavailable[0].Object).To(Equal(resTgt.Object))
			Expect(res.Health).To(Equal(thanos.Degraded))
		})

		It("reports data unavailable when the query returns no series", func() {
			querier.results[rangeNC] = thanos.RangeResult{}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(reasons(res)).To(Equal([]string{string(CodeDataUnavailable)}))
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("reports no series resolved when no step survives validation", func() {
			querier.results[rangeNC] = thanos.RangeResult{Series: []thanos.Matrix{matrix(map[string]string{"pod": "x"}, 1)}}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(reasons(res)).To(Equal([]string{string(CodeNoSeriesResolved)}), "the series has no cluster identity label")
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("fails without querying when the target has no matchers", func() {
			q := ncQuery()
			q.Target.Matchers = nil
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(BeEmpty())
			Expect(reasons(res)).To(Equal([]string{string(CodeEmptyScope)}))
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("fails for a definition the catalog does not have", func() {
			q := ncQuery()
			q.Entry = entry(uuid.New())
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(BeEmpty())
			Expect(reasons(res)).To(Equal([]string{string(CodeUnknownDefinition)}))
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("reports a disabled recipe without degrading health", func() {
			m, ok := ev.Catalog.ByID(resDef.String())
			Expect(ok).To(BeTrue())
			m.Disabled = "superseded"
			res, err := ev.Evaluate(ctx, []thanos.Query{
				ncQuery(),
				{Target: resTgt, Entry: entry(resDef), Bindings: bind("local-cluster", map[string]string{})},
			}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(reasons(res)).To(Equal([]string{string(CodeDisabled)}))
			Expect(res.Health).To(Equal(thanos.Running))
			Expect(querier.calls).To(HaveLen(1))
		})

		It("reports a disabled cluster-only recipe before the node identity check", func() {
			m, ok := ev.Catalog.ByID(crDef.String())
			Expect(ok).To(BeTrue())
			m.Disabled = "superseded"
			q := thanos.Query{
				Target:   target(pmdictionary.ClassClusterResource, "spoke-1", map[string]string{"cluster": "spoke-1"}),
				Entry:    entry(crDef),
				Bindings: bind("spoke-1", map[string]string{"job": "uwl"}),
			}
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(BeEmpty(), "a disabled recipe must not be queried")
			Expect(reasons(res)).To(Equal([]string{string(CodeDisabled)}))
			Expect(res.Health).To(Equal(thanos.Degraded), "nothing ran, but a disabled mapping is not a health failure")
		})

		It("stays running when a disabled cluster-only recipe accompanies a healthy one", func() {
			m, ok := ev.Catalog.ByID(crDef.String())
			Expect(ok).To(BeTrue())
			m.Disabled = "superseded"
			disabled := thanos.Query{
				Target:   target(pmdictionary.ClassClusterResource, "spoke-1", map[string]string{"cluster": "spoke-1"}),
				Entry:    entry(crDef),
				Bindings: bind("spoke-1", map[string]string{"job": "uwl"}),
			}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery(), disabled}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(HaveLen(1), "only the healthy recipe is queried")
			Expect(reasons(res)).To(Equal([]string{string(CodeDisabled)}))
			Expect(res.Health).To(Equal(thanos.Running))
		})

		It("keeps the usable steps and reports an ambiguous one", func() {
			labels := map[string]string{"cluster": "spoke-1"}
			dup := matrix(map[string]string{"cluster": "spoke-1", "instance": "b"}, 9)
			querier.results[rangeNC] = thanos.RangeResult{Series: []thanos.Matrix{matrix(labels, 4, 5, 6), dup}}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(2))
			Expect(res.Samples[0].EvaluationTime).To(Equal(time.Unix(1300, 0)))
			Expect(reasons(res)).To(Equal([]string{string(CodeAmbiguousSeries)}))
			Expect(res.Unavailable[0].EvaluationTime).ToNot(BeNil(), "the dropped step keeps its time")
			Expect(*res.Unavailable[0].EvaluationTime).To(Equal(time.Unix(1000, 0)))
			Expect(res.Health).To(Equal(thanos.Degraded))
		})

		It("reports a missing interior step as unavailable coverage", func() {
			// 10:00 and 10:10 with a 5-minute step leaves 10:05 uncovered.
			labels := map[string]string{"cluster": "spoke-1"}
			first := thanos.Matrix{Labels: labels, Points: []thanos.Sample{
				{Labels: labels, Value: 4, Timestamp: time.Unix(1000, 0)},
				{Labels: labels, Value: 6, Timestamp: time.Unix(1600, 0)},
			}}
			querier.results[rangeNC] = thanos.RangeResult{Series: []thanos.Matrix{first}}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(2))
			Expect(res.Unavailable).To(HaveLen(1))
			Expect(res.Unavailable[0].EvaluationTime).ToNot(BeNil())
			Expect(*res.Unavailable[0].EvaluationTime).To(Equal(time.Unix(1300, 0)))
			Expect(res.Unavailable[0].Reason).To(Equal(string(CodeDataUnavailable)))
			Expect(res.Health).To(Equal(thanos.Degraded), "partial coverage is degraded, not failed")
		})

		It("fails when every expected step is missing", func() {
			querier.results[rangeNC] = thanos.RangeResult{}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(BeEmpty())
			Expect(res.Health).To(Equal(thanos.Failed))
		})
	})

	Describe("series attribution", func() {
		crQuery := func() thanos.Query {
			return thanos.Query{Target: crTarget, Entry: entry(crDef), Bindings: bind("spoke-1", map[string]string{"job": "uwl"})}
		}

		It("does not attribute another node's series to the target", func() {
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", "node": "n2", "job": "uwl"}, 40),
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(BeEmpty(), "node n2's reading must not be reported as node n1's")
			Expect(reasons(res)).To(Equal([]string{string(CodeNoSeriesResolved)}))
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("keeps only the requested node's series when both are returned", func() {
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl"}, 40, 41),
				matrix(map[string]string{"cluster": "spoke-1", "node": "n2", "job": "uwl"}, 90, 91),
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).ToNot(BeEmpty())
			for _, s := range res.Samples {
				Expect(s.Object).To(Equal(crTarget.Object))
				Expect(s.Value).To(BeElementOf(40.0, 41.0), "node n2's values must not appear")
			}
		})

		It("does not attribute a series that cannot prove its node identity", func() {
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", "job": "uwl"}, 40),
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(BeEmpty())
			Expect(reasons(res)).To(Equal([]string{string(CodeNoSeriesResolved)}))
		})

		It("reports a step whose only samples are another target's at that step's time", func() {
			own := map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl"}
			stale := map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl", ClusterIDLabel: uuid.NewString()}
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				{Labels: own, Points: []thanos.Sample{
					{Labels: own, Value: 40, Timestamp: time.Unix(1000, 0)},
					{Labels: own, Value: 42, Timestamp: time.Unix(1600, 0)},
				}},
				{Labels: stale, Points: []thanos.Sample{{Labels: stale, Value: 99, Timestamp: time.Unix(1300, 0)}}},
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(2))
			Expect(res.Unavailable).To(HaveLen(1), "one per-step entry, no whole-window entry")
			Expect(res.Unavailable[0].EvaluationTime).ToNot(BeNil())
			Expect(*res.Unavailable[0].EvaluationTime).To(Equal(time.Unix(1300, 0)))
			Expect(res.Unavailable[0].Reason).To(Equal(string(CodeNoSeriesResolved)))
			Expect(res.Health).To(Equal(thanos.Degraded))
		})

		It("stays running when foreign samples arrive beside the target's at every step", func() {
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl"}, 40, 41, 42),
				matrix(map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl", ClusterIDLabel: uuid.NewString()}, 90, 91, 92),
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(3))
			Expect(res.Unavailable).To(BeEmpty(), "every step was covered by the target's own series")
			Expect(res.Health).To(Equal(thanos.Running))
		})

		It("refuses a node target without a node identity matcher", func() {
			q := crQuery()
			q.Target.Matchers = map[string]string{"cluster": "spoke-1"}
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(querier.calls).To(BeEmpty(), "every node target would accept every node's series")
			Expect(res.Unavailable).To(Equal([]thanos.Missing{{Object: crTarget.Object, DefinitionID: &crDef, Reason: string(CodeNoSeriesResolved)}}))
			Expect(res.Health).To(Equal(thanos.Failed))
		})

		It("reports each series when a dimension label tells them apart", func() {
			// kubelet_volume_stats_* report one series per volume on a node; the
			// catalog's dimension overrides keep them apart instead of rejecting
			// the step as ambiguous.
			m, ok := ev.Catalog.ByID(crDef.String())
			Expect(ok).To(BeTrue())
			m.DimensionLabels = []string{"persistentvolumeclaim"}
			volA := map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl", "persistentvolumeclaim": "a"}
			volB := map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl", "persistentvolumeclaim": "b"}
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(volA, 40, 41, 42), matrix(volB, 50, 51, 52),
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Health).To(Equal(thanos.Running))
			Expect(res.Samples).To(HaveLen(6))
			volumes := map[string]bool{}
			for _, s := range res.Samples {
				volumes[s.Dimensions["persistentvolumeclaim"]] = true
			}
			Expect(volumes).To(HaveKey("a"))
			Expect(volumes).To(HaveKey("b"))
		})

		It("reports a missing step for one dimension even when another reports it", func() {
			m, ok := ev.Catalog.ByID(crDef.String())
			Expect(ok).To(BeTrue())
			m.DimensionLabels = []string{"persistentvolumeclaim"}
			volA := map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl", "persistentvolumeclaim": "a"}
			volB := map[string]string{"cluster": "spoke-1", "node": "n1", "job": "uwl", "persistentvolumeclaim": "b"}
			querier.results[rangeCR] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(volA, 40, 41, 42),
				{Labels: volB, Points: []thanos.Sample{
					{Labels: volB, Value: 50, Timestamp: time.Unix(1000, 0)},
					{Labels: volB, Value: 52, Timestamp: time.Unix(1600, 0)},
				}},
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{crQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(5))
			Expect(res.Unavailable).To(HaveLen(1), "volume b's missing middle step is not masked by volume a")
			Expect(res.Unavailable[0].EvaluationTime).ToNot(BeNil())
			Expect(*res.Unavailable[0].EvaluationTime).To(Equal(time.Unix(1300, 0)))
			Expect(res.Unavailable[0].Dimensions).To(Equal(map[string]string{"persistentvolumeclaim": "b"}))
			Expect(res.Unavailable[0].Reason).To(Equal(string(CodeDataUnavailable)))
			Expect(res.Health).To(Equal(thanos.Degraded))
		})

		It("accepts a short node name for an FQDN target", func() {
			fqdn := target(pmdictionary.ClassClusterResource, "spoke-1",
				map[string]string{"cluster": "spoke-1", "node": "node-1.example.com"})
			query := `node_mem{cluster="spoke-1",node="node-1.example.com",job="uwl"}`
			querier.results[query] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", "node": "node-1", "job": "uwl"}, 40),
			}}
			q := thanos.Query{Target: fqdn, Entry: entry(crDef), Bindings: bind("spoke-1", map[string]string{"job": "uwl"})}
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).ToNot(BeEmpty())
		})
	})

	Describe("cluster ID cross-check", func() {
		It("drops samples forwarded with another cluster's ID", func() {
			querier.results[rangeNC] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "spoke-1", ClusterIDLabel: uuid.NewString()}, 4),
			}}
			res, err := ev.Evaluate(ctx, []thanos.Query{ncQuery()}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(BeEmpty())
			Expect(reasons(res)).To(Equal([]string{string(CodeNoSeriesResolved)}))
		})

		It("does not check hub-collected physical-server series", func() {
			querier.results[rangeRes] = thanos.RangeResult{Series: []thanos.Matrix{
				matrix(map[string]string{"cluster": "local-cluster", pmdictionary.PhysicalServerIdentityLabel: "ns~bmh", ClusterIDLabel: uuid.NewString()}, 41, 42, 43),
			}}
			q := thanos.Query{Target: resTgt, Entry: entry(resDef), Bindings: bind("local-cluster", map[string]string{})}
			res, err := ev.Evaluate(ctx, []thanos.Query{q}, window)
			Expect(err).ToNot(HaveOccurred())
			Expect(res.Samples).To(HaveLen(3))
			Expect(res.Samples[0].Object).To(Equal(resTgt.Object))
			Expect(res.Health).To(Equal(thanos.Running))
		})
	})

	It("merges results in query order under concurrency", func() {
		querier.results[rangeRes] = thanos.RangeResult{Series: []thanos.Matrix{
			matrix(map[string]string{"cluster": "local-cluster", pmdictionary.PhysicalServerIdentityLabel: "ns~bmh"}, 41),
		}}
		ev.MaxConcurrent = 2
		res, err := ev.Evaluate(ctx, []thanos.Query{
			{Target: resTgt, Entry: entry(resDef), Bindings: bind("local-cluster", map[string]string{})},
			ncQuery(),
		}, window)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Samples).To(HaveLen(4))
		Expect(res.Samples[0].DefinitionID).To(Equal(resDef))
		Expect(res.Samples[1].DefinitionID).To(Equal(ncDef))
	})

	It("returns the context error when cancelled", func() {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		_, err := ev.Evaluate(cctx, []thanos.Query{ncQuery()}, window)
		Expect(err).To(MatchError(context.Canceled))
	})
})
