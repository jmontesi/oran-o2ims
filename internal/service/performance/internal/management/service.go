/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package management validates and projects virtual job and subscription definitions.
package management

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/getkin/kin-openapi/openapi3"

	"github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/repo"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/reporter"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/serviceconfig"
)

type Service struct {
	Repository         repo.ManagementRepository
	Catalog            pmdictionary.Catalog
	Types              pmdictionary.TypeLister
	Resolver           resolver.ScopeResolver
	Reporter           reporter.Reporter
	CollectionInterval func(context.Context) (time.Duration, error)
	ValidateCallback   func(context.Context, string) error
}

type Problem struct {
	Status int
	Detail string
}

func (p Problem) Error() string { return p.Detail }

var ErrUnavailable = Problem{http.StatusServiceUnavailable, "Performance management storage is unavailable"}

func invalid(detail string) Problem { return Problem{http.StatusBadRequest, detail} }

func (s Service) checkInterval(ctx context.Context, name string, seconds int) error {
	floor, err := s.CollectionInterval(ctx)
	if err != nil {
		return fmt.Errorf("read ACM interval: %w", err)
	}
	minimum := int(floor / time.Second)
	if seconds < minimum {
		return invalid(fmt.Sprintf("%s must be at least %d seconds", name, minimum))
	}
	return nil
}

// Validate the complete candidate after applying RFC 7396 deletions. Use the
// original JSON again for the conditional write so omitted fields stay omitted.
func merge[T any](current T, raw json.RawMessage, schema *openapi3.Schema) (T, error) {
	var candidate T
	data, err := json.Marshal(current)
	if err != nil {
		return candidate, fmt.Errorf("encode stored definition: %w", err)
	}
	var base, patch serviceconfig.Extensions
	if err := json.Unmarshal(data, &base); err != nil {
		return candidate, fmt.Errorf("decode stored definition: %w", err)
	}
	if err := json.Unmarshal(raw, &patch); err != nil || patch == nil {
		return candidate, invalid("Expected a JSON merge patch object")
	}
	merged := utils.MergePatchMap(base, patch)
	if err := schema.VisitJSON(merged); err != nil {
		return candidate, invalid("Patch would produce an invalid definition")
	}
	encoded, err := json.Marshal(merged)
	if err != nil {
		return candidate, fmt.Errorf("encode patched definition: %w", err)
	}
	if err := json.Unmarshal(encoded, &candidate); err != nil {
		return candidate, invalid("Invalid value in merge patch")
	}
	return candidate, nil
}

func (s Service) ValidateJob(ctx context.Context, def pm.MeasurementJobRequest) error {
	if err := s.checkInterval(ctx, "collectionInterval", def.CollectionInterval); err != nil {
		return err
	}
	entries, err := s.Catalog.Select(ctx, def.MeasurementSelectionCriteria)
	if errors.Is(err, pmdictionary.ErrInvalidSelection) || (err == nil && len(entries) == 0) {
		return invalid("measurementSelectionCriteria must select an advertised measurement")
	}
	if err != nil {
		return fmt.Errorf("select measurements: %w", err)
	}
	return nil
}

func (s Service) ValidateJobPatch(ctx context.Context, current pm.MeasurementJobRequest, raw json.RawMessage, schema *openapi3.Schema) error {
	candidate, err := merge(current, raw, schema)
	if err != nil {
		return err
	}
	return s.ValidateJob(ctx, candidate)
}
