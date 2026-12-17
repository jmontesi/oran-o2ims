/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"errors"
	"math"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

func sample(labels map[string]string, value float64, at time.Time) thanos.Sample {
	return thanos.Sample{Labels: labels, Value: value, Timestamp: at}
}

var _ = Describe("Normalize", func() {
	at := time.Unix(1796072400, 0)
	clusterMapping := &pmdictionary.Recipe{
		DefinitionID:   "d1",
		Class:          pmdictionary.ClassNodeCluster,
		IdentityLabels: []string{"cluster"},
	}

	It("keeps one series per identity and deduplicates equal copies", func() {
		series, diags, err := Normalize(clusterMapping, "count", []thanos.Sample{
			sample(map[string]string{"cluster": "a"}, 1, at),
			sample(map[string]string{"cluster": "a"}, 1, at.Add(time.Minute)),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(series).To(HaveLen(1))
		Expect(series[0].Timestamp).To(Equal(at.Add(time.Minute)))
		Expect(diags).To(ContainElement(HaveField("Code", DiagDeduplicated)))
	})

	It("rejects conflicting duplicates", func() {
		_, _, err := Normalize(clusterMapping, "count", []thanos.Sample{
			sample(map[string]string{"cluster": "a"}, 1, at),
			sample(map[string]string{"cluster": "a"}, 2, at),
		}, Options{})
		Expect(errors.Is(err, ErrAmbiguousSeries)).To(BeTrue())
	})

	It("keeps each drive's reading separate when sensor_id is a dimension", func() {
		driveMapping := &pmdictionary.Recipe{
			DefinitionID: "d2", Class: pmdictionary.ClassResource,
			IdentityLabels: []string{"cluster"}, DimensionLabels: []string{"sensor_id"},
		}
		labels := func(sensor string) map[string]string {
			return map[string]string{"cluster": "hub", "node_name": "ns~bmh-1", "sensor_id": sensor}
		}

		same, diags, err := Normalize(driveMapping, "status", []thanos.Sample{
			sample(labels("drive-a"), 1, at),
			sample(labels("drive-b"), 1, at),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(same).To(HaveLen(2), "equal readings from two drives must not collapse")
		Expect(diags).ToNot(ContainElement(HaveField("Code", DiagDeduplicated)))

		diff, _, err := Normalize(driveMapping, "status", []thanos.Sample{
			sample(labels("drive-a"), 1, at),
			sample(labels("drive-b"), 2, at),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(diff).To(HaveLen(2), "two drives reporting different values are not ambiguous")
		Expect(diff[0].Dimensions).To(HaveKey("sensor_id"))
	})

	It("drops non-finite values and series missing an identity label", func() {
		series, diags, err := Normalize(clusterMapping, "count", []thanos.Sample{
			sample(map[string]string{"cluster": "a"}, 1, at),
			sample(map[string]string{"cluster": "b"}, math.NaN(), at),
			sample(map[string]string{"node": "n1"}, 3, at),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(series).To(HaveLen(1))
		Expect(diags).To(ContainElement(HaveField("Code", DiagNonFinite)))
		Expect(diags).To(ContainElement(HaveField("Code", DiagMissingID)))
	})

	It("converts percent to ratio", func() {
		series, diags, err := Normalize(clusterMapping, "percent", []thanos.Sample{
			sample(map[string]string{"cluster": "a"}, 50, at),
		}, Options{Convention: ConventionPercentToRatio})
		Expect(err).ToNot(HaveOccurred())
		Expect(series[0].Value).To(Equal(0.5))
		Expect(series[0].ReportedUnit).To(Equal("ratio"))
		Expect(diags).To(ContainElement(HaveField("Code", DiagUnitConverted)))
	})

	It("marks an out-of-range value suspect", func() {
		series, diags, err := Normalize(clusterMapping, "boolean", []thanos.Sample{
			sample(map[string]string{"cluster": "a"}, 2, at),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(series[0].Suspect).To(BeTrue())
		Expect(diags).To(ContainElement(HaveField("Code", DiagOutOfRange)))
	})

	It("excludes identity, forwarding and fixed-matcher labels from dimensions", func() {
		m := &pmdictionary.Recipe{
			Class:          pmdictionary.ClassNodeCluster,
			IdentityLabels: []string{"cluster"},
			DimensionPolicy: &pmdictionary.DimensionPolicy{
				Mode: pmdictionary.DimensionModePreserveAll,
			},
			FixedMatchers: map[string]string{"resource": "cpu"},
		}
		series, _, err := Normalize(m, "count", []thanos.Sample{
			sample(map[string]string{
				"cluster": "a", "__name__": "x", ClusterIDLabel: "id",
				"tenant_id": "t", "resource": "cpu", "device": "eth0",
			}, 1, at),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(series[0].Dimensions).To(Equal(map[string]string{"device": "eth0"}))
	})

	It("keeps only listed sub-resource labels, never identity or forwarding labels", func() {
		m := &pmdictionary.Recipe{
			Class:           pmdictionary.ClassClusterResource,
			IdentityLabels:  []string{"cluster", "instance"},
			DimensionLabels: []string{"device", "instance", "tenant_id", "missing"},
		}
		series, _, err := Normalize(m, "count", []thanos.Sample{
			sample(map[string]string{
				"cluster": "a", "instance": "n1", "tenant_id": "t", "device": "sda", "pod": "p",
			}, 1, at),
		}, Options{})
		Expect(err).ToNot(HaveOccurred())
		Expect(series[0].Dimensions).To(Equal(map[string]string{"device": "sda"}))
	})
})

var _ = Describe("applyConvention", func() {
	series := func(values ...float64) []Series {
		out := make([]Series, len(values))
		for i, v := range values {
			out[i] = Series{Value: v}
		}
		return out
	}
	values := func(s []Series) []float64 {
		out := make([]float64, len(s))
		for i := range s {
			out[i] = s[i].Value
		}
		return out
	}

	DescribeTable("rewrites values into the requested convention",
		func(unit string, conv Convention, in []float64, wantUnit string, want []float64, wantDiag Code) {
			out, gotUnit, diags := applyConvention(unit, series(in...), conv)
			Expect(gotUnit).To(Equal(wantUnit))
			Expect(values(out)).To(Equal(want))
			if wantDiag == "" {
				Expect(diags).To(BeEmpty())
				return
			}
			Expect(diags).To(ConsistOf(HaveField("Code", wantDiag)))
			for _, s := range out {
				Expect(s.ReportedUnit).To(Equal(wantUnit))
			}
		},
		Entry("percent to ratio", "percent", ConventionPercentToRatio, []float64{50, 100}, "ratio", []float64{0.5, 1}, DiagUnitConverted),
		Entry("percent already reported as a ratio is not divided again", "percent", ConventionPercentToRatio,
			[]float64{0.25, 1}, "ratio", []float64{0.25, 1}, DiagPercentAsRatio),
		Entry("ratio to percent", "ratio", ConventionRatioToPercent, []float64{0.5, 1}, "percent", []float64{50, 100}, DiagUnitConverted),
		Entry("keep leaves percent alone", "percent", ConventionKeep, []float64{50}, "percent", []float64{50}, Code("")),
		Entry("a ratio under percent-to-ratio is unchanged", "ratio", ConventionPercentToRatio, []float64{0.5}, "ratio", []float64{0.5}, Code("")),
		Entry("a percent under ratio-to-percent is unchanged", "percent", ConventionRatioToPercent, []float64{50}, "percent", []float64{50}, Code("")),
		Entry("another unit is unchanged", "bytes", ConventionPercentToRatio, []float64{50}, "bytes", []float64{50}, Code("")),
		Entry("no series", "percent", ConventionPercentToRatio, []float64{}, "percent", []float64{}, Code("")),
	)
})

var _ = Describe("Options.SkewTolerance", func() {
	It("defaults when unset and honors a configured value", func() {
		Expect(Options{}.SkewTolerance()).To(Equal(DefaultSampleSkewTolerance))
		Expect(Options{SampleSkewTolerance: time.Minute}.SkewTolerance()).To(Equal(time.Minute))
	})
})
