/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanos

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

const okBody = `{"status":"success","warnings":["w1"],"data":{"resultType":"vector","result":[
 {"metric":{"cluster":"spoke-1"},"value":[1796072497.43,"0.25"]},
 {"metric":{"cluster":"spoke-2"},"value":[1796072497.43,"NaN"]}]}}`

const matrixBody = `{"status":"success","warnings":["w"],"data":{"resultType":"matrix","result":[
 {"metric":{"cluster":"spoke-1"},"values":[[1796072400,"0.5"],[1796072460,"1"]]},
 {"metric":{"cluster":"spoke-2"},"values":[]}]}}`

var _ = Describe("Parse", func() {
	It("decodes an instant vector, preserving NaN and timestamps", func() {
		r, err := Parse([]byte(okBody))
		Expect(err).ToNot(HaveOccurred())
		Expect(r.Samples).To(HaveLen(2))
		Expect(r.Samples[0].Value).To(Equal(0.25))
		Expect(r.Samples[0].Labels).To(HaveKeyWithValue("cluster", "spoke-1"))
		Expect(math.IsNaN(r.Samples[1].Value)).To(BeTrue())
		Expect(r.Samples[0].Timestamp).To(Equal(time.UnixMilli(1796072497430).UTC()))
		Expect(r.Warnings).To(Equal([]string{"w1"}))
	})

	DescribeTable("rejects malformed bodies",
		func(body string) {
			_, err := Parse([]byte(body))
			Expect(err).To(HaveOccurred())
		},
		Entry("error status", `{"status":"error","errorType":"bad_data","error":"parse error"}`),
		Entry("matrix result", `{"status":"success","data":{"resultType":"matrix","result":[]}}`),
		Entry("bad value", `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"x"]}]}}`),
		Entry("bad json", `{`),
		Entry("bad timestamp", `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":["x","1"]}]}}`),
	)
})

var _ = Describe("ParseRange", func() {
	It("decodes a matrix and carries warnings", func() {
		rr, err := ParseRange([]byte(matrixBody))
		Expect(err).ToNot(HaveOccurred())
		Expect(rr.Series).To(HaveLen(2))
		Expect(rr.Series[0].Points).To(HaveLen(2))
		Expect(rr.Series[0].Points[1].Value).To(Equal(1.0))
		Expect(rr.Series[0].Labels).To(HaveKeyWithValue("cluster", "spoke-1"))
		Expect(rr.Warnings).To(Equal([]string{"w"}))
		Expect(rr.Series[0].Points[0].Timestamp).To(Equal(time.UnixMilli(1796072400000).UTC()))
	})

	DescribeTable("rejects malformed bodies",
		func(body string) {
			_, err := ParseRange([]byte(body))
			Expect(err).To(HaveOccurred())
		},
		Entry("vector result", `{"status":"success","data":{"resultType":"vector","result":[]}}`),
		Entry("error status", `{"status":"error","errorType":"bad_data","error":"nope"}`),
		Entry("bad json", `{`),
		Entry("bad pair", `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[["x","1"]]}]}}`),
		Entry("bad value", `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1,2]]}]}}`),
	)
})

var _ = Describe("Client series", func() {
	It("sends the matchers and window and returns the label sets", func() {
		var got url.Values
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/series" {
				http.NotFound(w, r)
				return
			}
			got = r.URL.Query()
			_, _ = w.Write([]byte(`{"status":"success","data":[{"__name__":"up","cluster":"a"}]}`))
		}))
		defer srv.Close()

		series, err := (&Client{BaseURL: srv.URL, HTTP: srv.Client()}).Series(context.Background(),
			[]string{`{__name__="up"}`, `{__name__="down"}`}, time.Unix(100, 0), time.Unix(200, 0))
		Expect(err).ToNot(HaveOccurred())
		Expect(series).To(Equal([]map[string]string{{"__name__": "up", "cluster": "a"}}))
		Expect(got["match[]"]).To(Equal([]string{`{__name__="up"}`, `{__name__="down"}`}))
		Expect(got.Get("start")).To(Equal("100.000"))
		Expect(got.Get("end")).To(Equal("200.000"))
		Expect(got.Get("partial_response")).To(Equal("false"))
	})

	DescribeTable("fails on a bad series response",
		func(status int, body string, want error) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()
			_, err := (&Client{BaseURL: srv.URL, HTTP: srv.Client()}).Series(context.Background(), []string{"up"}, time.Now(), time.Now())
			Expect(err).To(HaveOccurred())
			if want != nil {
				Expect(err).To(MatchError(want))
			}
		},
		Entry("error status", http.StatusOK, `{"status":"error","errorType":"bad_data","error":"boom"}`, ErrQuery),
		Entry("undecodable body", http.StatusOK, `not json`, nil),
		Entry("HTTP error", http.StatusServiceUnavailable, `down`, nil),
	)
})

var _ = Describe("Client instant query", func() {
	It("sends the default request and the bearer token", func() {
		var gotMethod, gotQuery, gotPartial, gotRes, gotAuth string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/prefix/api/v1/query" {
				http.NotFound(w, r)
				return
			}
			q := r.URL.Query()
			gotMethod, gotQuery, gotPartial, gotRes = r.Method, q.Get("query"), q.Get("partial_response"), q.Get("max_source_resolution")
			gotAuth = r.Header.Get("Authorization")
			_, _ = w.Write([]byte(okBody))
		}))
		defer srv.Close()

		c := &Client{BaseURL: srv.URL + "/prefix/", HTTP: srv.Client(), Token: "t0k"}
		r, err := c.Query(context.Background(), `up{cluster="a"}`, time.Unix(100, 0))
		Expect(err).ToNot(HaveOccurred())
		Expect(r.Samples).To(HaveLen(2))
		Expect(gotMethod).To(Equal(http.MethodGet))
		Expect(gotQuery).To(Equal(`up{cluster="a"}`))
		Expect(gotPartial).To(Equal("false"))
		Expect(gotRes).To(Equal("0s"))
		Expect(gotAuth).To(Equal("Bearer t0k"))
	})

	It("returns the Prometheus error message on a non-200", func() {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"bad_data","error":"nope"}`))
		}))
		defer srv.Close()

		_, err := (&Client{BaseURL: srv.URL}).Query(context.Background(), "x", time.Now())
		Expect(err).To(HaveOccurred())
		Expect(errors.Is(err, ErrQuery)).To(BeTrue())
	})

	It("reports a non-JSON error body as text, not as a query error", func() {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>upstream unavailable</html>"))
		}))
		defer srv.Close()

		_, err := (&Client{BaseURL: srv.URL}).Query(context.Background(), "x", time.Now())
		Expect(err).To(MatchError(ContainSubstring("thanos HTTP 502: <html>upstream unavailable</html>")))
		Expect(errors.Is(err, ErrQuery)).To(BeFalse())
	})

	It("truncates a body only when it exceeds the limit", func() {
		Expect(truncate([]byte("abcdef"), 3)).To(Equal("abc"))
		Expect(truncate([]byte("abc"), 3)).To(Equal("abc"))
		Expect(truncate(nil, 3)).To(BeEmpty())
	})

	It("fails on a response larger than MaxResponseBytes", func() {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(strings.Repeat("x", 64)))
		}))
		defer srv.Close()

		_, err := (&Client{BaseURL: srv.URL, MaxResponseBytes: 32}).Query(context.Background(), "x", time.Now())
		Expect(err).To(MatchError(ErrResponseTooLarge))
		Expect(err).To(MatchError(ContainSubstring("exceeds 32 bytes")))
	})

	It("accepts a response exactly at MaxResponseBytes", func() {
		body := `{"status":"success","data":{"resultType":"vector","result":[]}}`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(body))
		}))
		defer srv.Close()

		_, err := (&Client{BaseURL: srv.URL, MaxResponseBytes: int64(len(body))}).Query(context.Background(), "x", time.Now())
		Expect(err).ToNot(HaveOccurred())
	})

	It("rounds sample timestamps to the nearest millisecond", func() {
		res, err := Parse([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1.005,"1"]}]}}`))
		Expect(err).ToNot(HaveOccurred())
		Expect(res.Samples[0].Timestamp.UnixMilli()).To(Equal(int64(1005)))
	})

	It("honors a cancelled context", func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := (&Client{BaseURL: "http://127.0.0.1:1"}).Query(ctx, "x", time.Now())
		Expect(errors.Is(err, context.Canceled)).To(BeTrue())
	})

	It("rejects an unparseable base URL", func() {
		_, err := (&Client{BaseURL: "http://[::1"}).Query(context.Background(), "up", time.Now())
		Expect(err).To(HaveOccurred())
	})
})

var _ = Describe("Client range query", func() {
	It("sends start/end/step and no time parameter", func() {
		var gotPath, gotStart, gotEnd, gotStep, gotPartial, gotTime string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			q := r.URL.Query()
			gotStart, gotEnd, gotStep = q.Get("start"), q.Get("end"), q.Get("step")
			gotPartial, gotTime = q.Get("partial_response"), q.Get("time")
			_, _ = w.Write([]byte(matrixBody))
		}))
		defer srv.Close()

		c := NewClient(srv.URL, "")
		c.HTTP = srv.Client()
		rr, err := c.QueryRange(context.Background(), "up", time.Unix(100, 0), time.Unix(160, 0), 15*time.Second)
		Expect(err).ToNot(HaveOccurred())
		Expect(rr.Series).To(HaveLen(2))
		Expect(rr.Warnings).To(Equal([]string{"w"}))
		Expect(gotPath).To(Equal("/api/v1/query_range"))
		Expect(gotStart).To(Equal("100.000"))
		Expect(gotEnd).To(Equal("160.000"))
		Expect(gotStep).To(Equal("15.000"))
		Expect(gotPartial).To(Equal("false"))
		Expect(gotTime).To(BeEmpty())
	})

	It("surfaces an HTTP error", func() {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"status":"error","errorType":"bad_data","error":"nope"}`))
		}))
		defer srv.Close()

		_, err := (&Client{BaseURL: srv.URL}).QueryRange(context.Background(), "up", time.Unix(0, 0), time.Unix(60, 0), time.Second)
		Expect(errors.Is(err, ErrQuery)).To(BeTrue())
	})

	It("rejects a malformed range body", func() {
		bad := `{"status":"success","data":{"resultType":"vector","result":[]}}`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(bad))
		}))
		defer srv.Close()

		_, err := (&Client{BaseURL: srv.URL}).QueryRange(context.Background(), "up", time.Unix(0, 0), time.Unix(60, 0), time.Second)
		Expect(errors.Is(err, ErrQuery)).To(BeTrue())
	})
})

var _ = Describe("Client request shape", func() {
	It("sends exactly the default parameters for a zero-value client", func() {
		var got []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = append(got, r.URL.Path+"?"+r.URL.RawQuery)
			writeBodyFor(w, r)
		}))
		defer srv.Close()

		c := &Client{BaseURL: srv.URL, HTTP: srv.Client()}
		_, err := c.Query(context.Background(), "up", time.Unix(100, 0))
		Expect(err).ToNot(HaveOccurred())
		_, err = c.QueryRange(context.Background(), "up", time.Unix(100, 0), time.Unix(160, 0), 15*time.Second)
		Expect(err).ToNot(HaveOccurred())
		Expect(got).To(Equal([]string{
			"/api/v1/query?max_source_resolution=0s&partial_response=false&query=up&time=100.000",
			"/api/v1/query_range?end=160.000&max_source_resolution=0s&partial_response=false&query=up&start=100.000&step=15.000",
		}))
	})

	DescribeTable("sends the configured resolution and partial-response setting",
		func(res string, partial bool) {
			var gotRes, gotPartial string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				gotRes, gotPartial = q.Get("max_source_resolution"), q.Get("partial_response")
				writeBodyFor(w, r)
			}))
			defer srv.Close()

			c := &Client{BaseURL: srv.URL, HTTP: srv.Client(), MaxSourceResolution: res, AllowPartialResponse: partial}
			_, err := c.Query(context.Background(), "up", time.Unix(100, 0))
			Expect(err).ToNot(HaveOccurred())

			wantRes := res
			if wantRes == "" {
				wantRes = "0s"
			}
			Expect(gotRes).To(Equal(wantRes))
			Expect(gotPartial).To(Equal(strconv.FormatBool(partial)))
		},
		Entry("empty resolution", "", false),
		Entry("raw", "0s", false),
		Entry("auto", "auto", true),
		Entry("five minutes", "5m", false),
		Entry("one hour", "1h", true),
	)

	DescribeTable("rejects an invalid resolution before sending",
		func(res string) {
			var requests int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests++
				_, _ = w.Write([]byte(okBody))
			}))
			defer srv.Close()

			c := &Client{BaseURL: srv.URL, HTTP: srv.Client(), MaxSourceResolution: res}
			_, err := c.Query(context.Background(), "up", time.Unix(100, 0))
			Expect(errors.Is(err, ErrInvalidResolution)).To(BeTrue())
			_, err = c.QueryRange(context.Background(), "up", time.Unix(100, 0), time.Unix(160, 0), time.Minute)
			Expect(errors.Is(err, ErrInvalidResolution)).To(BeTrue())
			Expect(requests).To(Equal(0))
		},
		Entry("prometheus unit", "1d"),
		Entry("negative", "-5m"),
		Entry("garbage", "fast"),
		Entry("uppercase auto", "AUTO"),
	)
})

var _ = Describe("Fixture", func() {
	It("replays canned responses and reports a missing entry", func() {
		f := Fixture{"up": []byte(okBody)}
		_, err := f.Query(context.Background(), "up", time.Time{})
		Expect(err).ToNot(HaveOccurred())
		_, err = f.Query(context.Background(), "down", time.Time{})
		Expect(errors.Is(err, ErrNoFixture)).To(BeTrue())
	})

	It("implements range queries", func() {
		f := Fixture{"up": []byte(matrixBody)}
		rr, err := f.QueryRange(context.Background(), "up", time.Time{}, time.Time{}, time.Minute)
		Expect(err).ToNot(HaveOccurred())
		Expect(rr.Series).To(HaveLen(2))
		Expect(rr.Warnings).To(Equal([]string{"w"}))
		_, err = f.QueryRange(context.Background(), "down", time.Time{}, time.Time{}, time.Minute)
		Expect(errors.Is(err, ErrNoFixture)).To(BeTrue())
	})

	It("honors a cancelled context", func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := (Fixture{}).Query(ctx, "up", time.Time{})
		Expect(errors.Is(err, context.Canceled)).To(BeTrue())
		_, err = (Fixture{"up": []byte(matrixBody)}).QueryRange(ctx, "up", time.Time{}, time.Time{}, time.Minute)
		Expect(errors.Is(err, context.Canceled)).To(BeTrue())
	})

	It("loads from a file and rejects bad or missing files", func() {
		dir := GinkgoT().TempDir()
		good := filepath.Join(dir, "good.json")
		bad := filepath.Join(dir, "bad.json")
		Expect(os.WriteFile(good, []byte(`{"up":`+okBody+`}`), 0o600)).To(Succeed())
		Expect(os.WriteFile(bad, []byte(`{`), 0o600)).To(Succeed())

		f, err := LoadFixture(good)
		Expect(err).ToNot(HaveOccurred())
		Expect(f).To(HaveLen(1))
		_, err = LoadFixture(bad)
		Expect(err).To(HaveOccurred())
		_, err = LoadFixture(filepath.Join(dir, "missing.json"))
		Expect(err).To(HaveOccurred())
	})
})

// writeBodyFor answers an instant query with okBody and a range query with matrixBody.
func writeBodyFor(w http.ResponseWriter, r *http.Request) {
	body := okBody
	if strings.HasSuffix(r.URL.Path, "query_range") {
		body = matrixBody
	}
	_, _ = w.Write([]byte(body))
}
