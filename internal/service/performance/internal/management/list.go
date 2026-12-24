/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package management

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/google/uuid"

	"github.com/openshift-kni/oran-o2ims/internal/constants"
	"github.com/openshift-kni/oran-o2ims/internal/search"
	"github.com/openshift-kni/oran-o2ims/internal/service/common/api/middleware"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

const pageSize = 100
const marker = "nextpage_opaque_marker"

type Selection struct {
	schema           *openapi3.Schema
	include, exclude []string
	excludeDefault   bool
	adapter          *middleware.FilterAdapter
	filter           *search.Selector
	query            url.Values
	after            uuid.UUID
}

func property(schema *openapi3.Schema, name string) (*openapi3.Schema, bool) {
	if schema == nil {
		return nil, false
	}
	if schema.Items != nil {
		return property(schema.Items.Value, name)
	}
	if prop := schema.Properties[name]; prop != nil {
		return prop.Value, slices.Contains(schema.Required, name)
	}
	for _, part := range schema.AllOf {
		if prop, required := property(part.Value, name); prop != nil {
			return prop, required
		}
	}
	return nil, false
}

func validPath(schema *openapi3.Schema, path []string) bool {
	for _, name := range path {
		if name == "" || schema == nil {
			return false
		}
		if schema.AdditionalProperties.Has != nil && *schema.AdditionalProperties.Has {
			return true
		}
		if schema.AdditionalProperties.Schema != nil {
			schema = schema.AdditionalProperties.Schema.Value
			continue
		}
		schema, _ = property(schema, name)
		if schema == nil {
			return false
		}
	}
	return true
}

func Select(schema *openapi3.Schema, path string, all, fields, exclude, defaults, filter, next *string) (Selection, error) {
	q := Selection{schema: schema, query: url.Values{}}
	for name, value := range map[string]*string{"all_fields": all, "fields": fields, "exclude_fields": exclude, "exclude_default": defaults, "filter": filter} {
		if value != nil {
			q.query.Set(name, *value)
		}
	}
	if all != nil && (*all == "" || *all == "true") && (fields != nil || exclude != nil || defaults != nil) {
		return q, invalid("all_fields conflicts with other field selectors")
	}
	for _, flag := range []*string{all, defaults} {
		if flag != nil && *flag != "" && *flag != "true" && *flag != "false" {
			return q, invalid("Invalid field selection flag")
		}
	}
	q.excludeDefault = defaults != nil && *defaults != "false"
	for _, field := range []struct {
		source *string
		dest   *[]string
	}{{fields, &q.include}, {exclude, &q.exclude}} {
		if field.source == nil {
			continue
		}
		for _, item := range strings.Split(*field.source, ",") {
			name := strings.TrimSpace(item)
			if !validPath(schema, strings.Split(name, "/")) {
				return q, invalid("Unknown field in selection")
			}
			*field.dest = append(*field.dest, name)
		}
	}
	if filter != nil {
		var err error
		q.adapter, err = middleware.NewFilterAdapterWithSchemas(slog.Default(), nil)
		if err != nil {
			return q, fmt.Errorf("initialize filter: %w", err)
		}
		q.filter, err = q.adapter.ParseFilter(*filter)
		if err != nil {
			return q, invalid("Invalid filter syntax")
		}
		for _, term := range q.filter.Terms {
			if !validPath(schema, term.Path) {
				return q, invalid("Unknown field in filter")
			}
		}
	}
	if next != nil {
		data, err := base64.RawURLEncoding.DecodeString(*next)
		if err != nil || len(data) != 24 || !bytes.Equal(data, q.token(path, uuid.UUID(data[:16]))) {
			return q, invalid("Invalid page marker")
		}
		q.after = uuid.UUID(data[:16])
	}
	return q, nil
}

func (q Selection) token(path string, id uuid.UUID) []byte {
	sum := sha256.Sum256([]byte(path + "?" + q.query.Encode() + "#" + id.String()))
	return append(id[:], sum[:8]...)
}

func (q Selection) link(path string, last uuid.UUID) *string {
	params := maps.Clone(q.query)
	params.Set(marker, base64.RawURLEncoding.EncodeToString(q.token(path, last)))
	link := "<" + constants.O2IMSPerformanceBaseURL + path + "?" + params.Encode() + ">; rel=\"next\""
	return &link
}

func (q Selection) includes(path string) bool {
	for _, name := range q.exclude {
		if name == path || strings.HasPrefix(path, name+"/") {
			return false
		}
	}
	for _, name := range q.include {
		if name == path || strings.HasPrefix(name, path+"/") || strings.HasPrefix(path, name+"/") {
			return true
		}
	}
	return len(q.include) == 0 && !q.excludeDefault
}

func (q Selection) Needs(name string) bool {
	if q.filter != nil {
		for _, term := range q.filter.Terms {
			if term.Path[0] == name {
				return true
			}
		}
	}
	return q.includes(name)
}

func (q Selection) project(value any, schema *openapi3.Schema, prefix string) {
	switch obj := value.(type) {
	case []any:
		for _, item := range obj {
			q.project(item, schema, prefix)
		}
	case map[string]any:
		for name, child := range obj {
			prop, required := property(schema, name)
			if !required && !q.includes(prefix+name) {
				delete(obj, name)
				continue
			}
			if required && prop.AdditionalProperties.Schema != nil {
				continue
			}
			q.project(child, prop, prefix+name+"/")
		}
	}
}

// Filter against the complete wire representation, then project only the
// optional fields. A separate lossless decode keeps large extension integers.
func project[T any](q Selection, item T) (T, bool, error) {
	var out T
	data, err := json.Marshal(item)
	if err != nil {
		return out, false, fmt.Errorf("encode result: %w", err)
	}
	if q.filter != nil {
		var wire map[string]any
		if err := json.Unmarshal(data, &wire); err != nil {
			return out, false, fmt.Errorf("decode filter input: %w", err)
		}
		ok, err := q.adapter.EvaluateSelector(q.filter, wire)
		if err != nil {
			return out, false, invalid("Filter cannot be applied to this attribute")
		}
		if !ok {
			return out, false, nil
		}
	}
	if len(q.include)+len(q.exclude) == 0 && !q.excludeDefault {
		return item, true, nil
	}
	var object serviceconfig.Extensions
	if err := json.Unmarshal(data, &object); err != nil {
		return out, false, fmt.Errorf("decode projection: %w", err)
	}
	q.project(map[string]any(object), q.schema, "")
	data, err = json.Marshal(object)
	if err != nil {
		return out, false, fmt.Errorf("encode projection: %w", err)
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return out, false, fmt.Errorf("decode projected record: %w", err)
	}
	return out, true, nil
}

func Project[T any](q Selection, item T) (T, error) {
	result, _, err := project(q, item)
	return result, err
}

// Scan stored definitions in bounded repository batches. Inventory-derived
// attributes are only available here, so the public cursor follows matching
// records and is independent of the repository's internal page boundaries.
func page[T, R any](ctx context.Context, q Selection, path string, seed []T, list func(context.Context, repo.PageRequest) (repo.Page[T], error), id func(T) uuid.UUID, render func(T) (R, error)) ([]R, *string, error) {
	compare := func(a, b T) int {
		left, right := id(a), id(b)
		return bytes.Compare(left[:], right[:])
	}
	// Merge the small set of preinstalled jobs with the ordered store pages.
	// A stored copy takes precedence, retaining its health and membership history.
	seed = slices.Clone(seed)
	slices.SortFunc(seed, compare)
	items := make([]R, 0)
	last := q.after
	var request repo.PageRequest
	for {
		var batch repo.Page[T]
		if list != nil {
			var err error
			batch, err = list(ctx, request)
			if err != nil {
				return nil, nil, fmt.Errorf("list definitions: %w", err)
			}
			if batch.Next != "" && batch.Next == request.Next {
				return nil, nil, fmt.Errorf("repository returned a repeated page marker")
			}
		}
		for len(batch.Items) > 0 || (batch.Next == "" && len(seed) > 0) {
			var row T
			if len(batch.Items) == 0 || (len(seed) > 0 && compare(seed[0], batch.Items[0]) < 0) {
				row, seed = seed[0], seed[1:]
			} else {
				row, batch.Items = batch.Items[0], batch.Items[1:]
				if len(seed) > 0 && id(row) == id(seed[0]) {
					seed = seed[1:]
				}
			}
			key := id(row)
			if bytes.Compare(key[:], last[:]) <= 0 {
				continue
			}
			item, err := render(row)
			if err != nil {
				return nil, nil, err
			}
			out, ok, err := project(q, item)
			if err != nil {
				return nil, nil, err
			}
			if !ok {
				continue
			}
			if len(items) == pageSize {
				return items, q.link(path, last), nil
			}
			items = append(items, out)
			last = key
		}
		if batch.Next == "" {
			return items, nil, nil
		}
		request.Next = batch.Next
	}
}

func (s Service) Jobs(ctx context.Context, q Selection) ([]pm.MeasurementJob, *string, error) {
	seed, err := s.TierZero(ctx)
	if err != nil {
		return nil, nil, err
	}
	var list func(context.Context, repo.PageRequest) (repo.Page[models.MeasurementJob], error)
	if s.Repository != nil {
		list = s.Repository.ListJobs
	}
	return page(ctx, q, constants.MeasurementJobsPath, seed, list, func(job models.MeasurementJob) uuid.UUID { return job.ID }, func(job models.MeasurementJob) (pm.MeasurementJob, error) { return s.Metadata(ctx, job, q) })
}

func (s Service) Subscriptions(ctx context.Context, q Selection) ([]pm.PerformanceSubscriptionInfo, *string, error) {
	if s.Repository == nil {
		return nil, nil, ErrUnavailable
	}
	return page(ctx, q, constants.PerformanceSubscriptionsPath, nil, s.Repository.ListSubscriptions, func(sub models.PerformanceSubscription) uuid.UUID { return sub.ID }, func(sub models.PerformanceSubscription) (pm.PerformanceSubscriptionInfo, error) {
		return SubscriptionInfo(sub), nil
	})
}
