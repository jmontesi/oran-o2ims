/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanosmock

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

const vectorBody = `{"status":"success","data":{"resultType":"vector","result":[
 {"metric":{"cluster":"spoke-1","node":"n0"},"value":[1796072400,"1.5"]},
 {"metric":{"cluster":"spoke-1","node":"n1"},"value":[1796072400,"2.5"]}]}}`

func testFixture() thanos.Fixture {
	return thanos.Fixture{"q": json.RawMessage(vectorBody)}
}

func testClient(sc Scenario) *thanos.Client {
	s := New(testFixture(), sc)
	srv := httptest.NewServer(s)
	DeferCleanup(srv.Close)

	c := thanos.NewClient(srv.URL, "")
	c.HTTP = srv.Client()
	return c
}

var _ = Describe("Server", func() {
	It("serves an instant vector", func() {
		res, err := testClient(Scenario{}).Query(context.Background(), "q", time.Unix(1796072400, 0))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Samples).To(HaveLen(2))
		Expect(res.Samples[0].Value).To(Equal(1.5))
		Expect(res.Samples[1].Value).To(Equal(2.5))
	})

	It("returns no series for an absent metric", func() {
		res, err := testClient(Scenario{AbsentMetrics: []string{"q"}}).Query(context.Background(), "q", time.Now())
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Samples).To(BeEmpty())
	})

	It("returns an empty matrix for an absent metric on a range query", func() {
		now := time.Now()
		res, err := testClient(Scenario{AbsentMetrics: []string{"q"}}).QueryRange(context.Background(), "q", now.Add(-time.Minute), now, time.Minute)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Series).To(BeEmpty())
	})

	It("drops every second range series and warns on a partial response", func() {
		now := time.Now()
		res, err := testClient(Scenario{Partial: true}).QueryRange(context.Background(), "q", now.Add(-time.Minute), now, time.Minute)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Series).To(HaveLen(1))
		Expect(res.Warnings).ToNot(BeEmpty())
	})

	It("drops every second series and warns on a partial response", func() {
		res, err := testClient(Scenario{Partial: true}).Query(context.Background(), "q", time.Now())
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Samples).To(HaveLen(1))
		Expect(res.Warnings).To(HaveLen(1))
	})

	It("expands an instant fixture into a two-point range", func() {
		start := time.Unix(1796072400, 0)
		end := start.Add(2 * time.Minute)
		res, err := testClient(Scenario{}).QueryRange(context.Background(), "q", start, end, time.Minute)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Series).To(HaveLen(2))
		Expect(res.Series[0].Points).To(HaveLen(2))
		Expect(res.Series[0].Points[0].Timestamp).To(BeTemporally("==", start))
		Expect(res.Series[0].Points[1].Timestamp).To(BeTemporally("==", end))
	})

	It("repeats the start timestamp when asked", func() {
		start := time.Unix(1796072400, 0)
		res, err := testClient(Scenario{RepeatTimestamps: true}).
			QueryRange(context.Background(), "q", start, start.Add(time.Minute), time.Minute)
		Expect(err).ToNot(HaveOccurred())
		for _, point := range res.Series[0].Points {
			Expect(point.Timestamp).To(BeTemporally("==", start))
		}
	})

	It("skews every series after the first", func() {
		start := time.Unix(1796072400, 0)
		res, err := testClient(Scenario{Skew: 10 * time.Minute}).
			QueryRange(context.Background(), "q", start, start.Add(time.Minute), time.Minute)
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Series[0].Points[0].Timestamp).To(BeTemporally("==", start))
		Expect(res.Series[1].Points[0].Timestamp).To(BeTemporally("==", start.Add(10*time.Minute)))
	})

	DescribeTable("rejects bad requests",
		func(target string) {
			s := New(testFixture(), Scenario{})
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
			Expect(rec.Code).To(Equal(http.StatusBadRequest))
		},
		Entry("missing query", "/api/v1/query"),
		Entry("end before start", "/api/v1/query_range?query=q&start=1&end=0&step=60"),
		Entry("bad step", "/api/v1/query_range?query=q&start=1&end=2&step=abc"),
	)

	It("falls back to now for an invalid instant time", func() {
		s := New(testFixture(), Scenario{})
		rec := httptest.NewRecorder()
		s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/query?query=q&time=abc", nil))
		Expect(rec.Code).To(Equal(http.StatusOK))
	})
})
