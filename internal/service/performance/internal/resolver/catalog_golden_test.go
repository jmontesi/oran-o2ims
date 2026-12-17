/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// update rewrites the golden files instead of comparing against them:
// go test ./internal/service/performance/internal/resolver/ -update
var update = flag.Bool("update", false, "rewrite golden files")

const catalogGolden = "testdata/catalog.golden.json"

// Outcomes recorded for each recipe.
const (
	outcomeRendered     = "RENDERED"
	outcomeNoTargets    = "NO_TARGETS"
	outcomeDisabled     = "DISABLED"
	outcomeUnresolved   = "UNRESOLVED_SOURCE_BINDING"
	outcomeUnsupported  = "UNSUPPORTED"
	outcomeEmptyScope   = "EMPTY_SCOPE"
	outcomeRenderFailed = "RENDER_FAILED"
)

var tNode2 = uuid.MustParse("20000000-0000-0000-0000-000000000003")

// goldenLister is uuidLister with a second node that has no physical server,
// so the golden file shows both a hosted and an unhosted ClusterResource.
func goldenLister() *fakeLister {
	l := uuidLister()
	l.nodeClusters[0].ClusterResourceIDs = append(l.nodeClusters[0].ClusterResourceIDs, tNode2.String())
	l.clusterResources = append(l.clusterResources,
		ClusterResource{ID: tNode2.String(), Name: "node-2.example.com", TypeID: tNodeType.String()})
	return l
}

// goldenNames labels fixture objects by name so the golden file reads well.
var goldenNames = map[uuid.UUID]string{ //nolint:gochecknoglobals // test fixture
	tSpoke:  "spoke-1",
	tHub:    "local-cluster",
	tNode:   "node-1.example.com",
	tNode2:  "node-2.example.com",
	tServer: "ns~bmh-1",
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
	Tier0        bool           `json:"tier0,omitempty"`
	Outcome      string         `json:"outcome"`
	Detail       string         `json:"detail,omitempty"`
	Targets      []goldenTarget `json:"targets,omitempty"`
}

// renderOutcome classifies a Render error the way the evaluator does.
func renderOutcome(err error) string {
	switch {
	case errors.Is(err, ErrDisabled):
		return outcomeDisabled
	case errors.Is(err, ErrUnresolvedSourceBinding):
		return outcomeUnresolved
	case errors.Is(err, ErrUnsupported):
		return outcomeUnsupported
	case errors.Is(err, ErrEmptyScope):
		return outcomeEmptyScope
	}
	return outcomeRenderFailed
}

func shortClass(class string) string {
	return class[strings.LastIndex(class, ".")+1:]
}

// goldenCatalog resolves and renders every catalog recipe against the golden
// inventory, as the evaluator would with ACM's legacy collector bindings.
func goldenCatalog(ctx context.Context, c *pmdictionary.Store) []goldenEntry {
	tr := TargetResolver{Resolver: newResolver(goldenLister())}
	opts := Options{SourceBindings: LegacyCollectorBindings()}
	tier0 := map[*pmdictionary.Recipe]bool{}
	if group, ok := c.Group(pmdictionary.TierZeroGroup); ok {
		for _, recipes := range group {
			for _, m := range recipes {
				tier0[m] = true
			}
		}
	}

	entries := make([]goldenEntry, 0, len(c.Mappings))
	for _, m := range c.Mappings {
		e := goldenEntry{Class: shortClass(m.Class), Name: m.Name, DefinitionID: m.DefinitionID, Tier0: tier0[m]}
		targets, err := tr.Resolve(ctx, nil, pmdictionary.Entry{
			Definition: common.MeasurementDefinition{MeasureObjectClass: common.ObjectClass(m.Class)},
			Mapping:    pmdictionary.Mapping{ResourceIdentityLabels: m.IdentityLabels},
		})
		Expect(err).ToNot(HaveOccurred(), m.Name)

		e.Outcome = outcomeRendered
		if len(targets) == 0 {
			e.Outcome = outcomeNoTargets
		}
		for _, t := range targets {
			selector := strings.TrimPrefix(SourceBinding{Matchers: t.Matchers}.Selector(), ",")
			q, err := Render(m, selector, opts)
			if err != nil {
				e.Outcome, e.Detail, e.Targets = renderOutcome(err), err.Error(), nil
				break
			}
			e.Targets = append(e.Targets, goldenTarget{
				Object:            goldenNames[t.Object.ObjectId] + " (" + shortClass(string(t.Object.ObjectClass)) + ")",
				CollectingCluster: t.CollectingCluster,
				Matchers:          t.Matchers,
				PromQL:            q,
			})
		}
		entries = append(entries, e)
	}
	slices.SortFunc(entries, func(a, b goldenEntry) int {
		return strings.Compare(a.Class+"/"+a.Name+"/"+a.DefinitionID, b.Class+"/"+b.Name+"/"+b.DefinitionID)
	})
	return entries
}

var _ = Describe("Catalog golden file", Ordered, func() {
	var (
		store   *pmdictionary.Store
		entries []goldenEntry
	)

	BeforeAll(func(ctx SpecContext) {
		var err error
		store, err = pmdictionary.Load()
		Expect(err).ToNot(HaveOccurred())
		entries = goldenCatalog(ctx, store)
	})

	It("matches the expected targets and PromQL for every recipe", func() {
		path := filepath.Clean(catalogGolden)
		if *update {
			b, err := json.MarshalIndent(entries, "", "  ")
			Expect(err).ToNot(HaveOccurred())
			Expect(os.WriteFile(path, append(b, '\n'), 0o600)).To(Succeed())
		}
		b, err := os.ReadFile(path)
		Expect(err).ToNot(HaveOccurred(), "run with -update to create %s", catalogGolden)
		var want []goldenEntry
		Expect(json.Unmarshal(b, &want)).To(Succeed())

		Expect(entries).To(HaveLen(len(want)), "recipes were added or removed; rerun with -update and review the diff")
		for i := range want {
			Expect(entries[i]).To(Equal(want[i]), "%s/%s changed; rerun with -update and review the diff", want[i].Class, want[i].Name)
		}
	})

	It("records one entry per catalog recipe", func() {
		Expect(entries).To(HaveLen(len(store.Mappings)))
	})

	It("renders every tier-0 measure", func() {
		n := 0
		for _, e := range entries {
			if e.Tier0 {
				n++
				Expect(e.Outcome).To(Equal(outcomeRendered), "%s/%s: %s", e.Class, e.Name, e.Detail)
			}
		}
		Expect(n).To(BeNumerically(">", 0))
	})

	It("fills every template variable and keeps every target matcher", func() {
		for _, e := range entries {
			for _, t := range e.Targets {
				Expect(t.PromQL).ToNot(ContainSubstring("${"), "%s/%s", e.Class, e.Name)
				for k, v := range t.Matchers {
					Expect(t.PromQL).To(ContainSubstring(k+"="+Quote(v)), "%s/%s", e.Class, e.Name)
				}
			}
		}
	})

	It("collects physical servers on the hub by node_name and never targets the hub itself", func() {
		hub := goldenNames[tHub]
		for _, e := range entries {
			for _, t := range e.Targets {
				Expect(t.Object).ToNot(HavePrefix(hub+" "), "%s/%s", e.Class, e.Name)
				if e.Class == shortClass(pmdictionary.ClassResource) {
					Expect(t.CollectingCluster).To(Equal(hub), e.Name)
					Expect(t.Matchers).To(HaveKeyWithValue(pmdictionary.PhysicalServerIdentityLabel, goldenNames[tServer]), e.Name)
				} else {
					Expect(t.CollectingCluster).To(Equal(goldenNames[tSpoke]), "%s/%s", e.Class, e.Name)
				}
			}
		}
	})

	It("targets every object of the recipe's class", func() {
		want := map[string]int{
			shortClass(pmdictionary.ClassNodeCluster):     1,
			shortClass(pmdictionary.ClassClusterResource): 2,
			shortClass(pmdictionary.ClassResource):        1,
		}
		for _, e := range entries {
			if e.Outcome == outcomeRendered {
				Expect(e.Targets).To(HaveLen(want[e.Class]), "%s/%s", e.Class, e.Name)
			}
		}
	})

	It("refuses only for the known reasons", func() {
		counts := map[string]int{}
		for _, e := range entries {
			counts[e.Outcome]++
		}
		Expect(counts).To(Equal(map[string]int{
			outcomeRendered:    242,
			outcomeUnresolved:  41,
			outcomeUnsupported: 2,
			outcomeDisabled:    10,
		}))
	})
})
