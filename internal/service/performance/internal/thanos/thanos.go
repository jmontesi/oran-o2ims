/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package thanos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// DefaultMaxResponseBytes caps the response body when Client.MaxResponseBytes is zero.
const DefaultMaxResponseBytes int64 = 64 << 20

// errBodySnippetBytes bounds how much of a non-JSON error body is quoted in
// the returned error.
const errBodySnippetBytes int64 = 512

// Sample is one series from an instant-vector result.
type Sample struct {
	Labels    map[string]string
	Value     float64
	Timestamp time.Time
}

// InstantResult is an instant query result.
type InstantResult struct {
	Samples  []Sample
	Warnings []string
}

// Querier runs an instant query at time at.
type Querier interface {
	Query(ctx context.Context, promql string, at time.Time) (InstantResult, error)
}

// RangeQuerier runs a query over an interval. Clients that implement it can
// serve range reads; a Querier that does not is rejected by the caller.
type RangeQuerier interface {
	QueryRange(ctx context.Context, promql string, start, end time.Time, step time.Duration) (RangeResult, error)
}

// RangeResult is a range query result. Warnings carries the API's warnings
// (for example a partial response) so they are not lost for range reads.
type RangeResult struct {
	Series   []Matrix
	Warnings []string
}

// Matrix is one series from a range query.
type Matrix struct {
	Labels map[string]string
	Points []Sample
}

// ErrQuery is returned when the API reports an error status or an unexpected result type.
var ErrQuery = errors.New("query failed")

// ErrResponseTooLarge is returned when a response body exceeds MaxResponseBytes.
var ErrResponseTooLarge = errors.New("response too large")

// ErrInvalidResolution is returned when MaxSourceResolution is not "",
// "auto" or a non-negative duration. No request is sent.
var ErrInvalidResolution = errors.New("invalid max_source_resolution")

// Client serves the catalog's series probe.
var _ pmdictionary.SeriesProber = (*Client)(nil)

// defaultHTTP is shared by Clients with no HTTP client, so connections are reused.
var defaultHTTP = &http.Client{Timeout: 30 * time.Second} //nolint:gochecknoglobals // shared client

// Client queries the /api/v1/query and /api/v1/query_range endpoints over HTTP.
type Client struct {
	// BaseURL is the query API root, e.g. https://thanos-querier:9091.
	BaseURL string
	// HTTP carries the TLS config and timeouts. Nil means a default client.
	HTTP *http.Client
	// Token, when set, is sent as a bearer token.
	Token string
	// MaxResponseBytes caps the response body. Zero means DefaultMaxResponseBytes.
	MaxResponseBytes int64
	// MaxSourceResolution is sent as max_source_resolution. Empty means "0s"
	// (raw data only). "auto" lets Thanos pick downsampled blocks for long
	// ranges; a duration such as "5m" or "1h" caps the resolution used.
	MaxSourceResolution string
	// AllowPartialResponse, when true, sends partial_response=true. When false
	// (the default), a missing store fails the query rather than silently
	// dropping series. Partial answers still carry warnings, which callers
	// report as diagnostics.
	AllowPartialResponse bool
}

// NewClient builds a Client for baseURL. HTTP is left nil so the caller can
// inject the transport used to reach the query API.
func NewClient(baseURL, token string) *Client {
	return &Client{BaseURL: baseURL, Token: token}
}

// Query implements Querier. By default it asks Thanos for raw
// (non-downsampled) data and to fail rather than return a partial response,
// so a missing store cannot silently drop series.
func (c *Client) Query(ctx context.Context, promql string, at time.Time) (InstantResult, error) {
	params, err := c.commonParams(promql)
	if err != nil {
		return InstantResult{}, err
	}
	params.Set("time", formatTime(at))
	body, err := c.get(ctx, "query", params)
	if err != nil {
		return InstantResult{}, err
	}
	return Parse(body)
}

// QueryRange implements RangeQuerier against the /api/v1/query_range endpoint,
// with the same resolution and partial-response settings as Query.
func (c *Client) QueryRange(ctx context.Context, promql string, start, end time.Time, step time.Duration) (RangeResult, error) {
	params, err := c.commonParams(promql)
	if err != nil {
		return RangeResult{}, err
	}
	params.Set("start", formatTime(start))
	params.Set("end", formatTime(end))
	params.Set("step", strconv.FormatFloat(step.Seconds(), 'f', 3, 64))
	body, err := c.get(ctx, "query_range", params)
	if err != nil {
		return RangeResult{}, err
	}
	return ParseRange(body)
}

// Series implements the /api/v1/series endpoint: the label sets of the series
// that match any of matchers between start and end. Partial responses follow
// AllowPartialResponse, so a missing store cannot hide a series.
func (c *Client) Series(ctx context.Context, matchers []string, start, end time.Time) ([]map[string]string, error) {
	params := url.Values{
		"match[]":          matchers,
		"start":            {formatTime(start)},
		"end":              {formatTime(end)},
		"partial_response": {strconv.FormatBool(c.AllowPartialResponse)},
	}
	body, err := c.get(ctx, "series", params)
	if err != nil {
		return nil, err
	}
	var r struct {
		apiStatus
		Data []map[string]string `json:"data"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("decode series response: %w", err)
	}
	if err := r.check(); err != nil {
		return nil, err
	}
	return r.Data, nil
}

// commonParams returns the parameters shared by instant and range queries, so
// the two paths cannot drift apart. It validates MaxSourceResolution first.
func (c *Client) commonParams(promql string) (url.Values, error) {
	res := c.MaxSourceResolution
	if res == "" {
		res = "0s"
	}
	if err := validResolution(res); err != nil {
		return nil, err
	}
	return url.Values{
		"query":                 {promql},
		"partial_response":      {strconv.FormatBool(c.AllowPartialResponse)},
		"max_source_resolution": {res},
	}, nil
}

// validResolution accepts "auto" or a non-negative Go duration ("0s", "5m",
// "1h"). Prometheus-only units such as "1d" are rejected.
func validResolution(s string) error {
	if s == "auto" {
		return nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 0 {
		return fmt.Errorf("%w: %q (want \"auto\" or a non-negative duration such as \"0s\", \"5m\", \"1h\")",
			ErrInvalidResolution, s)
	}
	return nil
}

// get runs one API request and returns the response body on a 200.
func (c *Client) get(ctx context.Context, endpoint string, params url.Values) ([]byte, error) {
	u, err := url.Parse(strings.TrimRight(c.BaseURL, "/") + "/api/v1/" + endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse thanos URL: %w", err)
	}
	u.RawQuery = params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build thanos request: %w", err)
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}

	hc := c.HTTP
	if hc == nil {
		hc = defaultHTTP
	}
	resp, err := hc.Do(req) //nolint:gosec // URL is operator-supplied, not user input
	if err != nil {
		return nil, fmt.Errorf("thanos request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	limit := c.MaxResponseBytes
	if limit <= 0 {
		limit = DefaultMaxResponseBytes
	}
	// Read one byte past the cap so an oversized body fails clearly instead
	// of as truncated JSON.
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read thanos response: %w", err)
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("%w: thanos response exceeds %d bytes", ErrResponseTooLarge, limit)
	}
	if resp.StatusCode == http.StatusOK {
		return body, nil
	}
	// Prometheus returns a JSON error body for bad queries; prefer its message.
	if _, perr := Parse(body); errors.Is(perr, ErrQuery) {
		return nil, fmt.Errorf("thanos HTTP %d: %w", resp.StatusCode, perr)
	}
	return nil, fmt.Errorf("thanos HTTP %d: %s", resp.StatusCode, truncate(body, errBodySnippetBytes))
}

// formatTime renders a timestamp as Prometheus API seconds with milliseconds.
func formatTime(t time.Time) string {
	return strconv.FormatFloat(float64(t.UnixMilli())/1000, 'f', 3, 64)
}

func truncate(b []byte, limit int64) string {
	if int64(len(b)) <= limit {
		return string(b)
	}
	return string(b[:limit])
}

// seriesResponse is the Prometheus HTTP API envelope shared by instant and
// range queries. Only the per-series shape differs, so it is generic.
// apiStatus is the status envelope every Prometheus HTTP API response shares.
type apiStatus struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

// check returns ErrQuery unless the API reported success.
func (a apiStatus) check() error {
	if a.Status != "success" {
		return fmt.Errorf("%w: %s: %s", ErrQuery, a.ErrorType, a.Error)
	}
	return nil
}

type seriesResponse[R any] struct {
	apiStatus
	Warnings []string `json:"warnings"`
	Data     struct {
		ResultType string `json:"resultType"`
		Result     []R    `json:"result"`
	} `json:"data"`
}

// instantSeries is one vector result entry: a single [timestamp, value] pair.
type instantSeries struct {
	Metric map[string]string `json:"metric"`
	Value  [2]any            `json:"value"`
}

// rangeSeries is one matrix result entry: a list of [timestamp, value] pairs.
type rangeSeries struct {
	Metric map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
}

// decodeResponse unmarshals body and enforces the status and result-type
// contract that every Prometheus-compatible endpoint shares.
func decodeResponse[R any](body []byte, wantResultType string) (seriesResponse[R], error) {
	var r seriesResponse[R]
	if err := json.Unmarshal(body, &r); err != nil {
		return r, fmt.Errorf("decode response: %w", err)
	}
	if err := r.check(); err != nil {
		return r, err
	}
	if r.Data.ResultType != wantResultType {
		return r, fmt.Errorf("%w: result type %q, want %s", ErrQuery, r.Data.ResultType, wantResultType)
	}
	return r, nil
}

// decodePoint turns one [timestamp, "value"] pair into a Sample.
func decodePoint(labels map[string]string, pair [2]any) (Sample, error) {
	ts, ok := pair[0].(float64)
	if !ok {
		return Sample{}, fmt.Errorf("decode response: bad timestamp %v", pair[0])
	}
	vs, ok := pair[1].(string)
	if !ok {
		return Sample{}, fmt.Errorf("decode response: bad value %v", pair[1])
	}
	v, err := strconv.ParseFloat(vs, 64)
	if err != nil {
		return Sample{}, fmt.Errorf("decode response: %w", err)
	}
	return Sample{Labels: labels, Value: v, Timestamp: time.UnixMilli(int64(math.Round(ts * 1000))).UTC()}, nil
}

// Parse decodes a Prometheus HTTP API instant query response body.
func Parse(body []byte) (InstantResult, error) {
	r, err := decodeResponse[instantSeries](body, "vector")
	if err != nil {
		return InstantResult{}, err
	}
	out := InstantResult{Warnings: r.Warnings, Samples: make([]Sample, 0, len(r.Data.Result))}
	for _, s := range r.Data.Result {
		sample, err := decodePoint(s.Metric, s.Value)
		if err != nil {
			return InstantResult{}, err
		}
		out.Samples = append(out.Samples, sample)
	}
	return out, nil
}

// ParseRange decodes a Prometheus HTTP API range query response body.
func ParseRange(body []byte) (RangeResult, error) {
	r, err := decodeResponse[rangeSeries](body, "matrix")
	if err != nil {
		return RangeResult{}, err
	}
	out := make([]Matrix, 0, len(r.Data.Result))
	for _, s := range r.Data.Result {
		m := Matrix{Labels: s.Metric, Points: make([]Sample, 0, len(s.Values))}
		for _, pair := range s.Values {
			sample, err := decodePoint(s.Metric, pair)
			if err != nil {
				return RangeResult{}, err
			}
			m.Points = append(m.Points, sample)
		}
		out = append(out, m)
	}
	return RangeResult{Series: out, Warnings: r.Warnings}, nil
}
