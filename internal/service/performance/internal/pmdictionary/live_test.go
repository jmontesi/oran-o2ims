/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
)

// Recipes from the embedded catalog used below.
const (
	capacityMetric    = "cluster:capacity_cpu_cores:sum" // clusterCpuCapacityCores
	fsAvailMetric     = "node_filesystem_avail_bytes"    // filesystemUtilization, with fsSizeMetric
	fsSizeMetric      = "node_filesystem_size_bytes"
	alertsMetric      = "ALERTS" // NodeCluster ALERTS: needs a verified platform channel
	deferredMetric    = "node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate"
	cpuMetric         = "instance:node_cpu_utilisation:rate1m" // cpuUtilization
	nodeClusterDictID = "18a690d0-9d2e-5de6-947b-0f436098edf0"
)

type fakeAllowlists struct {
	allow Allowlist
	err   error
	calls int
}

func (f *fakeAllowlists) Allowlist(context.Context) (Allowlist, error) {
	f.calls++
	return f.allow, f.err
}

type fakeSeries struct {
	present  map[string]bool
	err      error
	matchers []string
}

func (f *fakeSeries) Series(_ context.Context, matchers []string, _, _ time.Time) ([]map[string]string, error) {
	f.matchers = matchers
	var out []map[string]string
	for name := range f.present {
		out = append(out, map[string]string{"__name__": name, "cluster": "spoke-1"})
	}
	return out, f.err
}

type fakeTypes struct {
	types []ObjectType
	err   error
}

func (f *fakeTypes) ObjectTypes(context.Context) ([]ObjectType, error) {
	return f.types, f.err
}

func platformAllowlist(metrics ...string) Allowlist {
	names := map[string]struct{}{}
	for _, m := range metrics {
		names[m] = struct{}{}
	}
	return Allowlist{ChannelMetricsList: names}
}

func mustRecipe(c *Store, class, name string) *Recipe {
	m, ok := c.ByName(class, name)
	Expect(ok).To(BeTrue(), class+"/"+name)
	return m
}

var _ = ginkgo.Describe("LiveCatalog", func() {
	var (
		ctx    context.Context
		store  *Store
		allow  *fakeAllowlists
		series *fakeSeries
		live   *LiveCatalog
	)

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		var err error
		store, err = Load()
		Expect(err).ToNot(HaveOccurred())
		allow = &fakeAllowlists{allow: platformAllowlist(capacityMetric, fsAvailMetric, fsSizeMetric, alertsMetric,
			deferredMetric, "kube_node_status_allocatable_cpu_cores")}
		series = &fakeSeries{}
		live = &LiveCatalog{Store: store, Allowlists: allow, Series: series}
	})

	entryOf := func(class, name string) Entry {
		e, err := live.entry(mustRecipe(store, class, name))
		Expect(err).ToNot(HaveOccurred())
		return e
	}

	ginkgo.Describe("discovery", func() {
		ginkgo.It("lists each class dictionary with only its advertised definitions", func() {
			dicts, err := live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(dicts).To(HaveLen(3))
			byClass := map[common.ObjectClass][]string{}
			for _, d := range dicts {
				Expect(d.ObjectTypeId).To(Equal(uuid.Nil))
				for _, def := range d.PerformanceMeasureDefinitions {
					byClass[d.MeasureObjectClass] = append(byClass[d.MeasureObjectClass], def.MeasurementName)
				}
			}
			Expect(byClass[common.OranO2ImsClusterNodeCluster]).To(ConsistOf("clusterCpuCapacityCores", "ALERTS"),
				"the deferred raw-read calculation is not advertised")
			Expect(byClass[common.OranO2ImsClusterClusterResource]).To(
				ConsistOf("filesystemUtilization", "filesystemAvailBytes", "filesystemSizeBytes"),
				"the disabled legacy recipe is not advertised")
			Expect(byClass[common.OranO2ImsResourceResource]).To(BeEmpty())
		})

		ginkgo.It("gets a dictionary by ID and lists its definitions", func() {
			id := uuid.MustParse(nodeClusterDictID)
			d, err := live.GetDictionary(ctx, id)
			Expect(err).ToNot(HaveOccurred())
			Expect(d.PerformanceDictionaryId).To(Equal(id))
			Expect(d.MeasureObjectClass).To(Equal(common.OranO2ImsClusterNodeCluster))

			defs, err := live.ListDefinitions(ctx, id)
			Expect(err).ToNot(HaveOccurred())
			Expect(defs).To(Equal(d.PerformanceMeasureDefinitions))
		})

		ginkgo.It("serves a class dictionary for any type of that class with a stable derived ID", func() {
			typeID := uuid.New()
			d, err := live.GetDictionaryForType(ctx, common.OranO2ImsClusterNodeCluster, typeID)
			Expect(err).ToNot(HaveOccurred())
			Expect(d.ObjectTypeId).To(Equal(typeID))
			Expect(d.PerformanceDictionaryId).To(Equal(DictionaryID(ClassNodeCluster, typeID)))
			Expect(d.PerformanceDictionaryId).ToNot(Equal(uuid.MustParse(nodeClusterDictID)),
				"a per-type dictionary has its own ID, not the shipped class ID")
		})

		ginkgo.It("publishes one dictionary per inventory type and reads each back", func() {
			typeA, typeB := uuid.New(), uuid.New()
			live.Types = &fakeTypes{types: []ObjectType{
				{Class: ClassNodeCluster, TypeID: typeA},
				{Class: ClassNodeCluster, TypeID: typeB},
			}}
			dicts, err := live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(dicts).To(HaveLen(2))

			byType := map[uuid.UUID]common.PerformanceDictionary{}
			for _, d := range dicts {
				Expect(d.MeasureObjectClass).To(Equal(common.OranO2ImsClusterNodeCluster))
				Expect(d.PerformanceDictionaryId).To(Equal(DictionaryID(ClassNodeCluster, d.ObjectTypeId)))
				byType[d.ObjectTypeId] = d
			}
			Expect(byType).To(HaveLen(2))
			Expect(byType[typeA].PerformanceMeasureDefinitions).To(Equal(byType[typeB].PerformanceMeasureDefinitions),
				"every type of a class shares the class's definitions")

			for _, typeID := range []uuid.UUID{typeA, typeB} {
				id := DictionaryID(ClassNodeCluster, typeID)
				d, err := live.GetDictionary(ctx, id)
				Expect(err).ToNot(HaveOccurred())
				Expect(d.ObjectTypeId).To(Equal(typeID), "a listed dictionary reads back with its type")
				Expect(d.PerformanceMeasureDefinitions).To(Equal(byType[typeID].PerformanceMeasureDefinitions))

				defs, err := live.ListDefinitions(ctx, id)
				Expect(err).ToNot(HaveOccurred())
				Expect(defs).To(Equal(byType[typeID].PerformanceMeasureDefinitions))
			}

			again, err := live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(again).To(Equal(dicts), "the derived IDs are stable across calls")
		})

		ginkgo.It("skips a type whose class has no shipped dictionary", func() {
			live.Types = &fakeTypes{types: []ObjectType{{Class: "oran.o2ims.Unknown", TypeID: uuid.New()}}}
			dicts, err := live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(dicts).To(BeEmpty())
		})

		ginkgo.It("fails to publish dictionaries when the type source fails", func() {
			live.Types = &fakeTypes{err: errors.New("inventory down")}
			_, err := live.ListDictionaries(ctx)
			Expect(err).To(MatchError(ContainSubstring("list inventory types")))
			_, err = live.GetDictionary(ctx, uuid.New())
			Expect(err).To(MatchError(ContainSubstring("list inventory types")))
		})

		ginkgo.It("reports unknown dictionaries as not found", func() {
			_, err := live.GetDictionary(ctx, uuid.New())
			Expect(err).To(MatchError(ErrNotFound))
			_, err = live.ListDefinitions(ctx, uuid.New())
			Expect(err).To(MatchError(ErrNotFound))
			_, err = live.GetDictionaryForType(ctx, "oran.o2ims.Unknown", uuid.New())
			Expect(err).To(MatchError(ErrNotFound))
		})

		ginkgo.It("fails when the allowlist cannot be read", func() {
			allow.err = errors.New("forbidden")
			_, err := live.ListDictionaries(ctx)
			Expect(err).To(MatchError(allow.err))
			_, err = live.GetDictionary(ctx, uuid.MustParse(nodeClusterDictID))
			Expect(err).To(MatchError(allow.err))
		})

		ginkgo.It("reuses the allowlist within the TTL and rereads it after", func() {
			now := time.Unix(1000, 0)
			live.Now = func() time.Time { return now }
			_, err := live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			_, err = live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(allow.calls).To(Equal(1))

			now = now.Add(DefaultAllowlistTTL)
			_, err = live.ListDictionaries(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(allow.calls).To(Equal(2))
		})
	})

	ginkgo.Describe("catalog IDs that are not UUIDs", func() {
		ginkgo.It("fails discovery on a bad dictionary ID", func() {
			store.Dictionaries[0].ID = "dict-1"
			_, err := live.ListDictionaries(ctx)
			Expect(err).To(MatchError(ContainSubstring("performanceDictionaryId is not a UUID")))
		})

		ginkgo.It("fails discovery, selection and lookup on a bad definition ID", func() {
			m := mustRecipe(store, ClassNodeCluster, "clusterCpuCapacityCores")
			def := store.Definitions[m.DefinitionID]
			def.ID = "def-1"
			store.Definitions[m.DefinitionID] = def

			_, err := live.ListDictionaries(ctx)
			Expect(err).To(MatchError(ContainSubstring("ID is not a UUID")))
			_, err = live.Select(ctx, pm.MeasurementSelectionCriteria{SelectObjectClass: ClassNodeCluster})
			Expect(err).To(MatchError(ContainSubstring("ID is not a UUID")))
			_, err = live.Lookup(ctx, uuid.MustParse(m.DefinitionID))
			Expect(err).To(MatchError(ContainSubstring("ID is not a UUID")))
		})
	})

	ginkgo.Describe("Lookup", func() {
		ginkgo.It("converts the definition and recipe", func() {
			m := mustRecipe(store, ClassClusterResource, "filesystemUtilization")
			e, err := live.Lookup(ctx, uuid.MustParse(m.DefinitionID))
			Expect(err).ToNot(HaveOccurred())
			Expect(e.Definition.MeasurementName).To(Equal("filesystemUtilization"))
			Expect(e.Definition.MeasureObjectClass).To(Equal(common.OranO2ImsClusterClusterResource))
			Expect(e.Definition.MeasurementUnit).To(Equal(store.Definitions[m.DefinitionID].Unit))
			Expect(e.Mapping.SourceMetrics).To(ConsistOf(fsAvailMetric, fsSizeMetric))
			Expect(e.Mapping.PromQL).To(Equal(m.PromQL))
			Expect(e.Mapping.ResourceIdentityLabels).To(Equal(m.IdentityLabels))
			Expect(e.Mapping.MeasurementDimensionLabels).To(Equal(m.DimensionLabels))
		})

		ginkgo.It("resolves a definition that is not advertised", func() {
			m := mustRecipe(store, ClassClusterResource, "legacyAllocatableCpuCores")
			_, err := live.Lookup(ctx, uuid.MustParse(m.DefinitionID))
			Expect(err).ToNot(HaveOccurred())
		})

		ginkgo.It("reports an unknown definition as not found", func() {
			_, err := live.Lookup(ctx, uuid.New())
			Expect(err).To(MatchError(ErrNotFound))
		})
	})

	ginkgo.Describe("Select", func() {
		names := func(entries []Entry) []string {
			out := make([]string, len(entries))
			for i, e := range entries {
				out[i] = e.Definition.MeasurementName
			}
			return out
		}

		ginkgo.DescribeTable("selects advertised recipes",
			func(criteria pm.MeasurementSelectionCriteria, want []string) {
				got, err := live.Select(ctx, criteria)
				Expect(err).ToNot(HaveOccurred())
				Expect(names(got)).To(ConsistOf(want))
			},
			ginkgo.Entry("by name", pm.MeasurementSelectionCriteria{SelectMeasurementName: "clusterCpuCapacityCores"},
				[]string{"clusterCpuCapacityCores"}),
			ginkgo.Entry("by class", pm.MeasurementSelectionCriteria{SelectObjectClass: ClassNodeCluster},
				[]string{"clusterCpuCapacityCores", "ALERTS"}),
			ginkgo.Entry("by tier-0 group and class", pm.MeasurementSelectionCriteria{
				SelectMeasurementGroup: TierZeroGroup, SelectObjectClass: ClassNodeCluster,
			}, []string{"clusterCpuCapacityCores"}),
			ginkgo.Entry("a name that is not advertised", pm.MeasurementSelectionCriteria{SelectMeasurementName: "legacyAllocatableCpuCores"},
				[]string{}),
		)

		ginkgo.DescribeTable("rejects invalid criteria",
			func(criteria pm.MeasurementSelectionCriteria) {
				_, err := live.Select(ctx, criteria)
				Expect(err).To(MatchError(ErrInvalidSelection))
			},
			ginkgo.Entry("empty", pm.MeasurementSelectionCriteria{}),
			ginkgo.Entry("unknown key", pm.MeasurementSelectionCriteria{"measurementType": "GAUGE"}),
			ginkgo.Entry("unknown group", pm.MeasurementSelectionCriteria{SelectMeasurementGroup: "tier1"}),
		)

		ginkgo.It("fails when the allowlist cannot be read", func() {
			allow.err = errors.New("forbidden")
			_, err := live.Select(ctx, pm.MeasurementSelectionCriteria{SelectObjectClass: ClassNodeCluster})
			Expect(err).To(MatchError(allow.err))
		})
	})

	ginkgo.Describe("CheckAvailability", func() {
		from, until := time.Unix(1000, 0), time.Unix(2000, 0)

		ginkgo.It("binds an advertised recipe whose source series are present", func() {
			series.present = map[string]bool{fsAvailMetric: true, fsSizeMetric: true}
			a, err := live.CheckAvailability(ctx, entryOf(ClassClusterResource, "filesystemUtilization"), "spoke-1", from, until)
			Expect(err).ToNot(HaveOccurred())
			Expect(a.Advertised).To(BeTrue())
			Expect(a.Bindings).To(Equal([]SourceBinding{{
				CollectingCluster: "spoke-1", Matchers: map[string]string{}, ValidFrom: from, ValidUntil: &until,
			}}))
			Expect(series.matchers).To(ConsistOf(
				`{__name__="node_filesystem_avail_bytes",cluster="spoke-1"}`,
				`{__name__="node_filesystem_size_bytes",cluster="spoke-1"}`,
			))
		})

		ginkgo.It("leaves a recipe unbound when one source metric has no series", func() {
			series.present = map[string]bool{fsAvailMetric: true}
			a, err := live.CheckAvailability(ctx, entryOf(ClassClusterResource, "filesystemUtilization"), "spoke-1", from, until)
			Expect(err).ToNot(HaveOccurred())
			Expect(a).To(Equal(Availability{Advertised: true}))
		})

		ginkgo.DescribeTable("does not probe a recipe that is not advertised",
			func(class, name string) {
				a, err := live.CheckAvailability(ctx, entryOf(class, name), "spoke-1", from, until)
				Expect(err).ToNot(HaveOccurred())
				Expect(a).To(Equal(Availability{}))
				Expect(series.matchers).To(BeNil())
			},
			ginkgo.Entry("disabled by an override", ClassClusterResource, "legacyAllocatableCpuCores"),
			ginkgo.Entry("deferred raw-read calculation", ClassNodeCluster, deferredMetric),
			ginkgo.Entry("source not allowlisted", ClassNodeCluster, "clusterCpuUtilization"),
		)

		ginkgo.It("leaves a recipe unbound when its source channel is not verified", func() {
			a, err := live.CheckAvailability(ctx, entryOf(ClassNodeCluster, "ALERTS"), "spoke-1", from, until)
			Expect(err).ToNot(HaveOccurred())
			Expect(a).To(Equal(Availability{Advertised: true}))
			Expect(series.matchers).To(BeNil())
		})

		ginkgo.It("narrows the probe and binding with verified channel matchers", func() {
			live.VerifiedChannels = map[string]map[string]string{ChannelMetricsList: {"job": "federate"}}
			series.present = map[string]bool{alertsMetric: true}
			a, err := live.CheckAvailability(ctx, entryOf(ClassNodeCluster, "ALERTS"), "spoke-1", from, until)
			Expect(err).ToNot(HaveOccurred())
			Expect(a.Bindings).To(HaveLen(1))
			Expect(a.Bindings[0].Matchers).To(Equal(map[string]string{"job": "federate"}))
			Expect(series.matchers).To(Equal([]string{`{__name__="ALERTS",cluster="spoke-1",job="federate"}`}))
		})

		ginkgo.It("requires the verified source filter for cpuUtilization", func() {
			allow.allow = platformAllowlist(cpuMetric)
			entry := entryOf(ClassClusterResource, "cpuUtilization")

			// Without a verified channel the recipe is advertised but unbound;
			// it must not run with an unfiltered source scope.
			unbound, err := live.CheckAvailability(ctx, entry, "spoke-1", from, until)
			Expect(err).ToNot(HaveOccurred())
			Expect(unbound).To(Equal(Availability{Advertised: true}))
			Expect(series.matchers).To(BeNil())

			live.VerifiedChannels = map[string]map[string]string{ChannelMetricsList: {"job": "node-exporter"}}
			series.present = map[string]bool{cpuMetric: true}
			bound, err := live.CheckAvailability(ctx, entry, "spoke-1", from, until)
			Expect(err).ToNot(HaveOccurred())
			Expect(bound.Bindings).To(HaveLen(1))
			Expect(bound.Bindings[0].Matchers).To(Equal(map[string]string{"job": "node-exporter"}))
			Expect(series.matchers).To(Equal([]string{
				`{__name__="instance:node_cpu_utilisation:rate1m",cluster="spoke-1",job="node-exporter"}`,
			}), "the configured source filter reaches the probe")
		})

		ginkgo.It("fails without a collecting cluster", func() {
			_, err := live.CheckAvailability(ctx, entryOf(ClassNodeCluster, "clusterCpuCapacityCores"), "", from, until)
			Expect(err).To(HaveOccurred())
		})

		ginkgo.It("reports an unknown definition as not found", func() {
			e := entryOf(ClassNodeCluster, "clusterCpuCapacityCores")
			e.Definition.PerformanceMeasureDefinitionId = uuid.New()
			_, err := live.CheckAvailability(ctx, e, "spoke-1", from, until)
			Expect(err).To(MatchError(ErrNotFound))
		})

		ginkgo.It("fails when Thanos cannot be probed", func() {
			series.err = errors.New("thanos down")
			_, err := live.CheckAvailability(ctx, entryOf(ClassNodeCluster, "clusterCpuCapacityCores"), "spoke-1", from, until)
			Expect(err).To(MatchError(series.err))
		})

		ginkgo.It("fails when the allowlist cannot be read", func() {
			allow.err = errors.New("forbidden")
			_, err := live.CheckAvailability(ctx, entryOf(ClassNodeCluster, "clusterCpuCapacityCores"), "spoke-1", from, until)
			Expect(err).To(MatchError(allow.err))
		})
	})

	ginkgo.Describe("TierZeroJobs", func() {
		ginkgo.It("publishes one preinstalled job per class with an advertised tier-0 measure", func() {
			jobs, err := live.TierZeroJobs(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(jobs).To(HaveLen(2), "no physical-server tier-0 source is allowlisted")
			Expect(*jobs[0].Definition.ResourceScopeCriteria.ObjectClass).To(Equal(common.OranO2ImsClusterClusterResource))
			j := jobs[1]
			Expect(j.ID).To(Equal(uuid.NewSHA1(tierZeroNamespace, []byte(ClassNodeCluster))))
			Expect(j.Preinstalled).To(BeTrue())
			Expect(j.State).To(Equal(pm.ACTIVE))
			Expect(j.Status).To(Equal(pm.RUNNING), "ACTIVE requires a live status; IDLE is only for suspended jobs")
			Expect(j.Definition.CollectionInterval).To(Equal(300))
			Expect(j.Definition.MeasurementSelectionCriteria).To(Equal(pm.MeasurementSelectionCriteria{
				SelectMeasurementGroup: TierZeroGroup, SelectObjectClass: ClassNodeCluster,
			}))
			Expect(*j.Definition.ResourceScopeCriteria.ObjectClass).To(Equal(common.OranO2ImsClusterNodeCluster))

			selected, err := live.Select(ctx, j.Definition.MeasurementSelectionCriteria)
			Expect(err).ToNot(HaveOccurred())
			Expect(selected).To(HaveLen(1), "a preinstalled job selects its own measures")
		})

		ginkgo.It("keeps job IDs stable across calls", func() {
			first, err := live.TierZeroJobs(ctx)
			Expect(err).ToNot(HaveOccurred())
			second, err := live.TierZeroJobs(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(second[0].ID).To(Equal(first[0].ID))
		})

		ginkgo.It("uses the configured collection interval", func() {
			live.CollectionInterval = func(context.Context) (time.Duration, error) { return time.Minute, nil }
			jobs, err := live.TierZeroJobs(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(jobs[0].Definition.CollectionInterval).To(Equal(60))
		})

		ginkgo.It("fails when the collection interval cannot be read", func() {
			boom := errors.New("mco unavailable")
			live.CollectionInterval = func(context.Context) (time.Duration, error) { return 0, boom }
			_, err := live.TierZeroJobs(ctx)
			Expect(err).To(MatchError(boom))
		})

		ginkgo.It("fails when the allowlist cannot be read", func() {
			allow.err = errors.New("forbidden")
			_, err := live.TierZeroJobs(ctx)
			Expect(err).To(MatchError(allow.err))
		})

		ginkgo.It("publishes nothing for a catalog without tier-0 data", func() {
			delete(store.groups, TierZeroGroup)
			jobs, err := live.TierZeroJobs(ctx)
			Expect(err).ToNot(HaveOccurred())
			Expect(jobs).To(BeEmpty())
		})
	})
})
