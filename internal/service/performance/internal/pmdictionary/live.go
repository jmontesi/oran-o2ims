/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	common "github.com/openshift-kni/oran-o2ims/internal/service/common/api/generated"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

// Measurement selection keys, as they appear in a job's measurementSelectionCriteria.
const (
	SelectMeasurementGroup = "measurementGroup"
	SelectMeasurementName  = "measurementName"
	SelectObjectClass      = "measureObjectClass"
)

// TierZeroGroup is the measurementGroup of the preinstalled jobs' measures.
const TierZeroGroup = "tier0"

// DefaultTierZeroInterval is the preinstalled jobs' collection interval when
// LiveCatalog.CollectionInterval is nil: ACM's default scrape interval.
const DefaultTierZeroInterval = 5 * time.Minute

// DefaultAllowlistTTL is how long a LiveCatalog reuses the allowlist.
const DefaultAllowlistTTL = 60 * time.Second

var (
	// ErrNotFound means no dictionary or definition has the requested ID.
	ErrNotFound = errors.New("not found")
	// ErrInvalidSelection means measurementSelectionCriteria is empty or
	// uses an unknown key or group.
	ErrInvalidSelection = errors.New("invalid measurementSelectionCriteria")
)

// tierZeroNamespace seeds the stable preinstalled job IDs.
var tierZeroNamespace = uuid.MustParse("6f1c0b52-6a8e-4d3e-9d55-1e1a0f6f7c10") //nolint:gochecknoglobals // constant

// dictionaryNamespace seeds the stable per-type dictionary IDs.
var dictionaryNamespace = uuid.MustParse("5f0b3c0e-7a5e-4d2a-9a2e-6a1f0c9d8b71") //nolint:gochecknoglobals // constant

// DictionaryID returns the stable dictionary ID for a measure object class and
// one qualified inventory type. Every type of a class shares the class's
// definitions, but each gets its own ID so a lookup returns the type it names.
func DictionaryID(class string, typeID uuid.UUID) uuid.UUID {
	return uuid.NewSHA1(dictionaryNamespace, []byte(class+"/"+typeID.String()))
}

// SeriesProber lists the series matching any of matchers in a window.
// thanos.Client implements it.
type SeriesProber interface {
	Series(ctx context.Context, matchers []string, start, end time.Time) ([]map[string]string, error)
}

// LiveCatalog implements Catalog over the shipped Store. A recipe is
// advertised when an override has not disabled it, the MVP can evaluate it,
// and ACM's allowlist forwards every one of its source metrics on its
// channel. Discovery (dictionaries, Select, preinstalled jobs) shows only
// advertised recipes; Lookup resolves any mapped definition, so an existing
// job can still report its measures as unavailable.
type LiveCatalog struct {
	Store      *Store
	Allowlists AllowlistSource
	Series     SeriesProber
	// VerifiedChannels holds the verified extra source matchers per
	// sourceChannel, for recipes whose sourceScopeRequirement demands them.
	// An empty map means verified with no extra matchers. Such a recipe on a
	// channel absent here is advertised but has no source binding.
	VerifiedChannels map[string]map[string]string
	// CollectionInterval returns the preinstalled jobs' interval. Nil means
	// DefaultTierZeroInterval.
	CollectionInterval func(context.Context) (time.Duration, error)
	// TTL is how long the allowlist is reused. Zero means DefaultAllowlistTTL.
	TTL time.Duration
	// Now returns the current time. Nil means time.Now.
	Now func() time.Time
	// Types enumerates the inventory types to publish dictionaries for. Nil
	// falls back to one class-wide dictionary per measure object class, whose
	// ObjectTypeId is the nil UUID.
	Types TypeLister

	mu       sync.Mutex
	allow    Allowlist
	loadedAt time.Time
}

var _ Catalog = (*LiveCatalog)(nil)

// ListDictionaries implements Catalog. With a TypeLister it publishes one
// dictionary per inventory type, each with the stable ID DictionaryID derives
// and its own ObjectTypeId. Without one it falls back to one class-wide
// dictionary per measure object class with the nil-UUID ObjectTypeId.
func (l *LiveCatalog) ListDictionaries(ctx context.Context) ([]common.PerformanceDictionary, error) {
	allow, err := l.allowlist(ctx)
	if err != nil {
		return nil, err
	}
	if l.Types != nil {
		return l.typeDictionaries(ctx, allow)
	}
	out := make([]common.PerformanceDictionary, 0, len(l.Store.Dictionaries))
	for _, d := range l.Store.Dictionaries {
		pd, err := l.dictionary(d, allow)
		if err != nil {
			return nil, err
		}
		out = append(out, pd)
	}
	return out, nil
}

// typeDictionaries publishes one dictionary per inventory type of a class that
// has a shipped dictionary.
func (l *LiveCatalog) typeDictionaries(ctx context.Context, allow Allowlist) ([]common.PerformanceDictionary, error) {
	types, err := l.Types.ObjectTypes(ctx)
	if err != nil {
		return nil, fmt.Errorf("list inventory types: %w", err)
	}
	slices.SortFunc(types, func(a, b ObjectType) int {
		return cmp.Or(strings.Compare(a.Class, b.Class), strings.Compare(a.TypeID.String(), b.TypeID.String()))
	})
	out := make([]common.PerformanceDictionary, 0, len(types))
	for _, t := range types {
		d, ok := l.classDictionary(t.Class)
		if !ok {
			continue
		}
		pd, err := l.dictionary(d, allow)
		if err != nil {
			return nil, err
		}
		pd.ObjectTypeId = t.TypeID
		pd.PerformanceDictionaryId = DictionaryID(t.Class, t.TypeID)
		out = append(out, pd)
	}
	return out, nil
}

// classDictionary returns the shipped dictionary for class.
func (l *LiveCatalog) classDictionary(class string) (MeasureDictionary, bool) {
	for _, d := range l.Store.Dictionaries {
		if d.Class == class {
			return d, true
		}
	}
	return MeasureDictionary{}, false
}

// GetDictionary implements Catalog. It resolves both a shipped class-wide ID
// and a derived per-type ID.
func (l *LiveCatalog) GetDictionary(ctx context.Context, id uuid.UUID) (common.PerformanceDictionary, error) {
	pd, ok, err := l.findDictionary(ctx, func(d MeasureDictionary) bool { return d.ID == id.String() })
	if err != nil {
		return common.PerformanceDictionary{}, err
	}
	if ok {
		return pd, nil
	}
	if l.Types != nil {
		types, err := l.Types.ObjectTypes(ctx)
		if err != nil {
			return common.PerformanceDictionary{}, fmt.Errorf("list inventory types: %w", err)
		}
		for _, t := range types {
			if DictionaryID(t.Class, t.TypeID) == id {
				return l.GetDictionaryForType(ctx, common.ObjectClass(t.Class), t.TypeID)
			}
		}
	}
	return common.PerformanceDictionary{}, fmt.Errorf("%w: performanceDictionary %s", ErrNotFound, id)
}

// GetDictionaryForType implements Catalog. Every type of a class shares the
// class dictionary; the result carries typeID and its stable derived ID.
func (l *LiveCatalog) GetDictionaryForType(ctx context.Context, class common.ObjectClass, typeID uuid.UUID) (common.PerformanceDictionary, error) {
	pd, ok, err := l.findDictionary(ctx, func(d MeasureDictionary) bool { return d.Class == string(class) })
	if err != nil {
		return common.PerformanceDictionary{}, err
	}
	if !ok {
		return common.PerformanceDictionary{}, fmt.Errorf("%w: performanceDictionary for %s", ErrNotFound, class)
	}
	pd.ObjectTypeId = typeID
	pd.PerformanceDictionaryId = DictionaryID(string(class), typeID)
	return pd, nil
}

// ListDefinitions implements Catalog.
func (l *LiveCatalog) ListDefinitions(ctx context.Context, dictionaryID uuid.UUID) ([]common.MeasurementDefinition, error) {
	pd, err := l.GetDictionary(ctx, dictionaryID)
	if err != nil {
		return nil, err
	}
	return pd.PerformanceMeasureDefinitions, nil
}

// Lookup implements Catalog. It resolves any mapped definition, advertised or
// not; CheckAvailability reports whether it is advertised.
func (l *LiveCatalog) Lookup(_ context.Context, definitionID uuid.UUID) (Entry, error) {
	m, err := l.recipe(definitionID)
	if err != nil {
		return Entry{}, err
	}
	return l.entry(m)
}

// recipe returns the recipe for a definition ID, or ErrNotFound.
func (l *LiveCatalog) recipe(definitionID uuid.UUID) (*Recipe, error) {
	m, ok := l.Store.ByID(definitionID.String())
	if !ok {
		return nil, fmt.Errorf("%w: performanceMeasureDefinition %s", ErrNotFound, definitionID)
	}
	return m, nil
}

// Select implements Catalog. Criteria keys are AND-combined: measurementGroup
// (the only group is TierZeroGroup), measurementName and measureObjectClass.
// Only advertised recipes are selected.
func (l *LiveCatalog) Select(ctx context.Context, criteria pm.MeasurementSelectionCriteria) ([]Entry, error) {
	match, err := l.compileSelection(criteria)
	if err != nil {
		return nil, err
	}
	allow, err := l.allowlist(ctx)
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, m := range l.Store.Mappings {
		if !match(m) || !advertised(m, allow) {
			continue
		}
		e, err := l.entry(m)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// CheckAvailability implements Catalog. An advertised recipe gets one source
// binding for collectingCluster when Thanos holds a series of every source
// metric there within [from, until]; the binding covers the whole window.
func (l *LiveCatalog) CheckAvailability(ctx context.Context, entry Entry, collectingCluster string, from, until time.Time) (Availability, error) {
	if collectingCluster == "" {
		return Availability{}, errors.New("check availability: collecting cluster is empty")
	}
	m, err := l.recipe(entry.Definition.PerformanceMeasureDefinitionId)
	if err != nil {
		return Availability{}, err
	}
	allow, err := l.allowlist(ctx)
	if err != nil {
		return Availability{}, err
	}
	if !advertised(m, allow) {
		return Availability{}, nil
	}
	matchers, ok := l.sourceMatchers(m)
	if !ok {
		return Availability{Advertised: true}, nil
	}
	selectors := make([]string, len(m.SourceMetrics))
	for i, metric := range m.SourceMetrics {
		selectors[i] = seriesSelector(metric, collectingCluster, matchers)
	}
	series, err := l.Series.Series(ctx, selectors, from, until)
	if err != nil {
		return Availability{}, fmt.Errorf("probe source series for %s/%s: %w", m.Class, m.Name, err)
	}
	seen := map[string]bool{}
	for _, s := range series {
		seen[s[metricNameLabel]] = true
	}
	for _, metric := range m.SourceMetrics {
		if !seen[metric] {
			return Availability{Advertised: true}, nil
		}
	}
	return Availability{Advertised: true, Bindings: []SourceBinding{{
		CollectingCluster: collectingCluster,
		Matchers:          matchers,
		ValidFrom:         from,
		ValidUntil:        &until,
	}}}, nil
}

// TierZeroJobs implements Catalog: one preinstalled job per measure object
// class with at least one advertised TierZeroGroup measure. Job IDs are
// stable per class. Version is left zero for the repository to assign.
func (l *LiveCatalog) TierZeroJobs(ctx context.Context) ([]models.MeasurementJob, error) {
	group, ok := l.Store.Group(TierZeroGroup)
	if !ok {
		return nil, nil
	}
	allow, err := l.allowlist(ctx)
	if err != nil {
		return nil, err
	}
	interval := DefaultTierZeroInterval
	if l.CollectionInterval != nil {
		if interval, err = l.CollectionInterval(ctx); err != nil {
			return nil, fmt.Errorf("preinstalled job collection interval: %w", err)
		}
	}
	var jobs []models.MeasurementJob
	for _, class := range slices.Sorted(maps.Keys(group)) {
		if !slices.ContainsFunc(group[class], func(m *Recipe) bool { return advertised(m, allow) }) {
			continue
		}
		objectClass := pm.ObjectClass(class)
		jobs = append(jobs, models.MeasurementJob{
			ID: uuid.NewSHA1(tierZeroNamespace, []byte(class)),
			Definition: pm.MeasurementJobRequest{
				CollectionInterval: int(interval / time.Second),
				MeasurementSelectionCriteria: pm.MeasurementSelectionCriteria{
					SelectMeasurementGroup: TierZeroGroup,
					SelectObjectClass:      class,
				},
				ResourceScopeCriteria: &pm.ResourceScopeCriteria{ObjectClass: &objectClass},
			},
			State:        pm.ACTIVE,
			Status:       pm.RUNNING,
			Preinstalled: true,
		})
	}
	return jobs, nil
}

// allowlist returns the cached allowlist, re-reading it when the TTL elapsed.
func (l *LiveCatalog) allowlist(ctx context.Context) (Allowlist, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.Now != nil {
		now = l.Now()
	}
	ttl := l.TTL
	if ttl <= 0 {
		ttl = DefaultAllowlistTTL
	}
	if l.allow != nil && now.Sub(l.loadedAt) < ttl {
		return l.allow, nil
	}
	allow, err := l.Allowlists.Allowlist(ctx)
	if err != nil {
		return nil, fmt.Errorf("read ACM allowlist: %w", err)
	}
	l.allow, l.loadedAt = allow, now
	return allow, nil
}

// advertised reports whether the MVP can evaluate m and ACM forwards every
// one of its source metrics.
func advertised(m *Recipe, allow Allowlist) bool {
	if m.Disabled != "" || m.Availability == AvailabilityRequiresSourceCalculation || len(m.SourceMetrics) == 0 {
		return false
	}
	for _, metric := range m.SourceMetrics {
		if !allow.Allows(m.SourceChannel, metric) {
			return false
		}
	}
	return true
}

// sourceMatchers returns the verified extra matchers a recipe's source needs,
// or false when its channel requires matchers that are not verified.
func (l *LiveCatalog) sourceMatchers(m *Recipe) (map[string]string, bool) {
	if m.SourceScopeRequirement == nil {
		return map[string]string{}, true
	}
	matchers, ok := l.VerifiedChannels[m.SourceScopeRequirement.Channel]
	if !ok {
		return nil, false
	}
	return maps.Clone(matchers), true
}

// seriesSelector renders a series selector for metric on cluster with matchers.
func seriesSelector(metric, cluster string, matchers map[string]string) string {
	parts := []string{metricNameLabel + "=" + strconv.Quote(metric), "cluster=" + strconv.Quote(cluster)}
	for _, k := range slices.Sorted(maps.Keys(matchers)) {
		parts = append(parts, k+"="+strconv.Quote(matchers[k]))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// compileSelection compiles criteria into a recipe predicate.
func (l *LiveCatalog) compileSelection(criteria pm.MeasurementSelectionCriteria) (func(*Recipe) bool, error) {
	if len(criteria) == 0 {
		return nil, fmt.Errorf("%w: no selector", ErrInvalidSelection)
	}
	var members map[*Recipe]bool
	for k, v := range criteria {
		switch k {
		case SelectMeasurementName, SelectObjectClass:
		case SelectMeasurementGroup:
			group, ok := l.Store.Group(v)
			if !ok {
				return nil, fmt.Errorf("%w: unknown %s %q", ErrInvalidSelection, k, v)
			}
			members = map[*Recipe]bool{}
			for _, recipes := range group {
				for _, m := range recipes {
					members[m] = true
				}
			}
		default:
			return nil, fmt.Errorf("%w: unknown key %q", ErrInvalidSelection, k)
		}
	}
	name, byName := criteria[SelectMeasurementName]
	class, byClass := criteria[SelectObjectClass]
	return func(m *Recipe) bool {
		return (!byName || m.Name == name) &&
			(!byClass || m.Class == class) &&
			(members == nil || members[m])
	}, nil
}

// findDictionary projects the first dictionary match accepts; ok is false
// when none does.
func (l *LiveCatalog) findDictionary(ctx context.Context, match func(MeasureDictionary) bool) (common.PerformanceDictionary, bool, error) {
	i := slices.IndexFunc(l.Store.Dictionaries, match)
	if i < 0 {
		return common.PerformanceDictionary{}, false, nil
	}
	allow, err := l.allowlist(ctx)
	if err != nil {
		return common.PerformanceDictionary{}, false, err
	}
	pd, err := l.dictionary(l.Store.Dictionaries[i], allow)
	return pd, err == nil, err
}

// dictionary projects d with its advertised definitions.
func (l *LiveCatalog) dictionary(d MeasureDictionary, allow Allowlist) (common.PerformanceDictionary, error) {
	id, err := uuid.Parse(d.ID)
	if err != nil {
		return common.PerformanceDictionary{}, fmt.Errorf("dictionary %s: performanceDictionaryId is not a UUID: %w", d.Class, err)
	}
	defs := []common.MeasurementDefinition{}
	for _, m := range l.Store.Mappings {
		if m.Class != d.Class || !advertised(m, allow) {
			continue
		}
		def, err := l.definition(m)
		if err != nil {
			return common.PerformanceDictionary{}, err
		}
		defs = append(defs, def)
	}
	return common.PerformanceDictionary{
		MeasureObjectClass:            common.ObjectClass(d.Class),
		PerformanceDictionaryId:       id,
		PerformanceMeasureDefinitions: defs,
	}, nil
}

func (l *LiveCatalog) entry(m *Recipe) (Entry, error) {
	def, err := l.definition(m)
	if err != nil {
		return Entry{}, err
	}
	return Entry{Definition: def, Mapping: Mapping{
		SourceChannel:              m.SourceChannel,
		SourceMetrics:              slices.Clone(m.SourceMetrics),
		PromQL:                     m.PromQL,
		ResourceIdentityLabels:     slices.Clone(m.IdentityLabels),
		MeasurementDimensionLabels: slices.Clone(m.DimensionLabels),
	}}, nil
}

func (l *LiveCatalog) definition(m *Recipe) (common.MeasurementDefinition, error) {
	d := l.Store.Definitions[m.DefinitionID]
	id, err := uuid.Parse(d.ID)
	if err != nil {
		return common.MeasurementDefinition{}, fmt.Errorf("definition %s/%s: ID is not a UUID: %w", m.Class, m.Name, err)
	}
	def := common.MeasurementDefinition{
		CollectionMethod:               d.CollectionMethod,
		MeasureObjectClass:             common.ObjectClass(d.Class),
		MeasurementName:                d.Name,
		MeasurementUnit:                d.Unit,
		PerformanceMeasureDefinitionId: id,
		PerformanceMeasureId:           d.PerformanceMeasureID,
	}
	if d.Description != "" {
		def.Description = &d.Description
	}
	return def, nil
}
