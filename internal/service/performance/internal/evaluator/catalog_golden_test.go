/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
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

// The resolver's golden file: every catalog recipe with its targets and
// rendered PromQL. These specs replay it through the RangeEvaluator.
const resolverGolden = "../resolver/testdata/catalog.golden.json"

// unidentifiedNodeRecipes are the ClusterResource recipes whose mapping names
// no node identity label, so they render with only a cluster matcher. The
// evaluator reports them NO_SERIES_RESOLVED until an override adds the label.
// Their node label could not be confirmed: no lab cluster exports them.
var unidentifiedNodeRecipes = []string{ //nolint:gochecknoglobals // test fixture
	"descheduler:nodepressure:cpu:avg1m",
	"descheduler:nodeutilization:cpu:avg1m",
	"node_accelerator_card_info",
}

type goldenTarget struct {
	Object            string            `json:"object"`
	CollectingCluster string            `json:"collectingCluster"`
	Matchers          map[string]string `json:"matchers"`
	PromQL            string            `json:"promql"`
}

type goldenEntry struct {
	Class        string         `json:"class"`
	Name         string         `json:"name"`
	DefinitionID string         `json:"definitionId"`
	Outcome      string         `json:"outcome"`
	Targets      []goldenTarget `json:"targets"`
}

// goldenHub is the hub's name in the resolver's golden inventory.
const goldenHub = "local-cluster"

var (
	goldenNS = uuid.MustParse("6f1c2a5e-8a2b-4c0e-9d0a-000000000000")
	// The spoke's and hub's forwarded clusterID labels.
	goldenSpokeID = uuid.NewSHA1(goldenNS, []byte("spoke"))
	goldenHubID   = uuid.NewSHA1(goldenNS, []byte("hub"))
)

func loadResolverGolden() []goldenEntry {
	b, err := os.ReadFile(resolverGolden)
	if err != nil {
		panic(fmt.Sprintf("read %s: %v", resolverGolden, err))
	}
	var entries []goldenEntry
	if err := json.Unmarshal(b, &entries); err != nil {
		panic(fmt.Sprintf("parse %s: %v", resolverGolden, err))
	}
	return entries
}

// goldenTargetFor rebuilds a resolver.Target from a golden target, with
// stable synthetic IDs derived from the object label.
func goldenTargetFor(class string, g goldenTarget) resolver.Target {
	return resolver.Target{
		Object: pm.MeasuredResource{
			ObjectClass:  pm.ObjectClass(class),
			ObjectId:     uuid.NewSHA1(goldenNS, []byte(g.Object)),
			ObjectTypeId: uuid.NewSHA1(goldenNS, []byte(class)),
		},
		CollectingCluster:    g.CollectingCluster,
		ProvisionedClusterID: goldenSpokeID,
		Matchers:             g.Matchers,
	}
}

// inRange and outOfRange are sample values for a unit; outOfRange is false
// when the unit has no plausible range to break.
func inRange(unit string) float64 {
	switch unit {
	case unitRatio:
		return 0.5
	case unitPercent:
		return 50
	case "boolean":
		return 1
	case "celsius":
		return 40
	}
	return 42
}

func outOfRange(unit string) (float64, bool) {
	if b, ok := unitRanges[unit]; ok {
		return b.hi*2 + 1, true
	}
	if slices.Contains(nonNegativeUnits, unit) {
		return -1, true
	}
	return 0, false
}

// seriesLabels is what a source would report for target t: its matchers, every
// identity and dimension label the recipe reads, and the forwarded clusterID.
// The hub forwards its own clusterID for physical-server series.
func seriesLabels(m *pmdictionary.Recipe, t resolver.Target) map[string]string {
	labels := map[string]string{ClusterIDLabel: goldenSpokeID.String()}
	if t.CollectingCluster == goldenHub {
		labels[ClusterIDLabel] = goldenHubID.String()
	}
	for _, l := range slices.Concat(m.IdentityLabels, m.DimensionLabels) {
		labels[l] = "v-" + l
	}
	for k, v := range t.Matchers {
		labels[k] = v
	}
	return labels
}

// wantDimensions applies the catalog's keep-list: declared dimension labels
// that are neither identity nor forwarding labels.
func wantDimensions(m *pmdictionary.Recipe, labels map[string]string) map[string]string {
	dims := map[string]string{}
	for _, l := range m.DimensionLabels {
		if !slices.Contains(m.IdentityLabels, l) && !slices.Contains(ForwardingLabels, l) {
			dims[l] = labels[l]
		}
	}
	return dims
}

var _ = Describe("RangeEvaluator over every catalog recipe", func() {
	store, err := pmdictionary.Load()
	if err != nil {
		panic(err)
	}
	entries := loadResolverGolden()
	start, end := time.Unix(1000, 0), time.Unix(1600, 0)
	window := thanos.Window{Start: start, End: end, Step: 5 * time.Minute, IntervalFloor: 5 * time.Minute}
	steps := []time.Time{start, start.Add(5 * time.Minute), end}

	// Refused recipes have no golden targets; reuse a rendered recipe's
	// targets of the same class, since no query is issued for them.
	classTargets := map[string][]goldenTarget{}
	for _, e := range entries {
		if e.Outcome == "RENDERED" && classTargets[e.Class] == nil {
			classTargets[e.Class] = e.Targets
		}
	}

	type run struct {
		result  thanos.Result
		queries []string
	}
	evaluate := func(m *pmdictionary.Recipe, e goldenEntry, value float64, bound bool) (run, []resolver.Target) {
		gts := e.Targets
		if gts == nil {
			gts = classTargets[e.Class]
		}
		querier := &fakeRange{results: map[string]thanos.RangeResult{}}
		var queries []thanos.Query
		var targets []resolver.Target
		for _, g := range gts {
			t := goldenTargetFor(m.Class, g)
			targets = append(targets, t)
			labels := seriesLabels(m, t)
			mx := thanos.Matrix{Labels: labels}
			for _, at := range steps {
				mx.Points = append(mx.Points, thanos.Sample{Labels: labels, Value: value, Timestamp: at})
			}
			if g.PromQL != "" {
				querier.results[g.PromQL] = thanos.RangeResult{Series: []thanos.Matrix{mx}}
			}
			q := thanos.Query{
				Target: t,
				Entry: pmdictionary.Entry{Definition: common.MeasurementDefinition{
					PerformanceMeasureDefinitionId: uuid.MustParse(m.DefinitionID),
				}},
			}
			if bound {
				q.Bindings = []pmdictionary.SourceBinding{{
					CollectingCluster: t.CollectingCluster, Matchers: map[string]string{}, ValidFrom: start, ValidUntil: &end,
				}}
			}
			queries = append(queries, q)
		}
		ev := &RangeEvaluator{Catalog: store, Querier: querier}
		res, err := ev.Evaluate(context.Background(), queries, window)
		Expect(err).ToNot(HaveOccurred())
		var issued []string
		for _, c := range querier.calls {
			issued = append(issued, c.query)
		}
		return run{res, issued}, targets
	}

	expectMissing := func(r run, targets []resolver.Target, code Code, health thanos.Health) {
		Expect(r.queries).To(BeEmpty(), "a refused recipe issues no query")
		Expect(r.result.Samples).To(BeEmpty())
		Expect(r.result.Unavailable).To(HaveLen(len(targets)))
		for i, u := range r.result.Unavailable {
			Expect(u.Object).To(Equal(targets[i].Object))
			Expect(u.Reason).To(Equal(string(code)))
		}
		Expect(r.result.Health).To(Equal(health))
	}

	for _, e := range entries {
		m, ok := store.ByID(e.DefinitionID)
		if !ok {
			panic(fmt.Sprintf("golden recipe %s/%s is not in the catalog", e.Class, e.Name))
		}
		unit := store.Unit(m)

		It(fmt.Sprintf("%s %s/%s", strings.ToLower(e.Outcome), e.Class, e.Name), func() {
			switch e.Outcome {
			case "RENDERED":
				r, targets := evaluate(m, e, inRange(unit), true)
				unidentified := m.Class == pmdictionary.ClassClusterResource && slices.Contains(unidentifiedNodeRecipes, e.Name)
				Expect(identifiesNode(targets[0])).To(Equal(!unidentified),
					"only the listed cluster-only recipes lack a node identity matcher")
				if unidentified {
					// Every node target would accept every node's series.
					expectMissing(r, targets, CodeNoSeriesResolved, thanos.Failed)
					return
				}
				want := make([]string, len(e.Targets))
				for i, g := range e.Targets {
					want[i] = g.PromQL
				}
				Expect(r.queries).To(ConsistOf(want), "the evaluator renders the resolver's golden PromQL")
				Expect(r.result.Unavailable).To(BeEmpty())
				Expect(r.result.Health).To(Equal(thanos.Running))
				Expect(r.result.Samples).To(HaveLen(len(targets) * len(steps)))
				for i, s := range r.result.Samples {
					t := targets[i/len(steps)]
					Expect(s.Object).To(Equal(t.Object), "attributed to its own target")
					Expect(s.DefinitionID.String()).To(Equal(m.DefinitionID))
					Expect(s.EvaluationTime).To(Equal(steps[i%len(steps)]))
					Expect(s.Value).To(Equal(inRange(unit)))
					Expect(s.IsSuspect).To(BeFalse())
					Expect(s.Dimensions).To(Equal(wantDimensions(m, seriesLabels(m, t))))
				}

				if bad, ok := outOfRange(unit); ok {
					r, _ := evaluate(m, e, bad, true)
					Expect(r.result.Samples).ToNot(BeEmpty())
					for _, s := range r.result.Samples {
						Expect(s.IsSuspect).To(BeTrue(), "%g is outside the %s range", bad, unit)
					}
				}
			case "DISABLED":
				r, targets := evaluate(m, e, inRange(unit), true)
				expectMissing(r, targets, CodeDisabled, thanos.Degraded)
			case "UNSUPPORTED":
				r, targets := evaluate(m, e, inRange(unit), true)
				expectMissing(r, targets, CodeUnsupported, thanos.Degraded)
			case "UNRESOLVED_SOURCE_BINDING":
				// The catalog returns no binding for an unverified channel.
				r, targets := evaluate(m, e, inRange(unit), false)
				expectMissing(r, targets, CodeDataUnavailable, thanos.Failed)
			default:
				Fail("unexpected golden outcome " + e.Outcome)
			}
		})
	}
})
