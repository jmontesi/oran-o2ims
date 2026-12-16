/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package pmdictionary binds maintained O-RAN definitions to validated Prometheus recipes.
package pmdictionary

import (
	"context"
	"time"

	"github.com/google/uuid"
	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// Mapping describes one dictionary recipe. The keep-list distinguishes
// semantic dimensions from exporter labels. SourceMetrics enumerates every
// required input, including both operands of a derived measurement.
type Mapping struct {
	SourceChannel              string
	SourceMetrics              []string
	PromQL                     string
	ResourceIdentityLabels     []string
	MeasurementDimensionLabels []string
}

type Entry struct {
	Definition common.MeasurementDefinition
	Mapping    Mapping
}

// SourceBinding narrows a recipe to one verified forwarding source and its
// time coverage within a single collecting cluster.
type SourceBinding struct {
	CollectingCluster string
	Matchers          map[string]string
	ValidFrom         time.Time
	ValidUntil        *time.Time
}

// Availability separates allowlist eligibility from observed source coverage.
// Empty Bindings means no verified query can be made in the requested window.
type Availability struct {
	Advertised bool
	Bindings   []SourceBinding
}

// ObjectType names one qualified inventory type within a measure object class.
// Dictionaries are per type, so a client that lists one and later reads it back
// by ID keeps the type it started with.
type ObjectType struct {
	Class  string
	TypeID uuid.UUID
}

// TypeLister enumerates the inventory types a catalog should serve
// dictionaries for. It is optional: a LiveCatalog without one falls back to
// class-wide dictionaries whose ObjectTypeId is the nil UUID.
type TypeLister interface {
	ObjectTypes(ctx context.Context) ([]ObjectType, error)
}

// Catalog reads the shipped definitions. Live checks consult both ACM allowlist
// ConfigMaps and series presence in Thanos. They never depend on /api/v1/metadata.
type Catalog interface {
	ListDictionaries(context.Context) ([]common.PerformanceDictionary, error)
	GetDictionary(context.Context, uuid.UUID) (common.PerformanceDictionary, error)
	GetDictionaryForType(ctx context.Context, class common.ObjectClass, typeID uuid.UUID) (common.PerformanceDictionary, error)
	ListDefinitions(ctx context.Context, dictionaryID uuid.UUID) ([]common.MeasurementDefinition, error)
	Lookup(ctx context.Context, definitionID uuid.UUID) (Entry, error)
	Select(context.Context, pm.MeasurementSelectionCriteria) ([]Entry, error)
	CheckAvailability(ctx context.Context, entry Entry, collectingCluster string, from, until time.Time) (Availability, error)
	TierZeroJobs(context.Context) ([]models.MeasurementJob, error)
}
