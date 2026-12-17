/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"cmp"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
)

// Measure object classes, spelled as fully qualified names. They are the same
// FQNs the resolver's resourceScopeCriteria uses, so a mapping class and a
// scope objectClass compare directly.
const (
	ClassNodeCluster     = "oran.o2ims.cluster.NodeCluster"
	ClassClusterResource = "oran.o2ims.cluster.ClusterResource"
	ClassResource        = "oran.o2ims.resource.Resource"
)

// NodeIdentityLabels are the identity labels that name a node within a
// cluster: node-exporter series use "instance", kube-state-metrics use "node".
var NodeIdentityLabels = []string{"instance", "node"} //nolint:gochecknoglobals // catalog constant

// PhysicalServerIdentityLabel names a physical server in hardware series. Its
// value has the form "<namespace>~<BareMetalHost name>", which is not the OS
// hostname.
const PhysicalServerIdentityLabel = "node_name"

// AvailabilityRequiresSourceCalculation marks a recipe whose only read path
// is the deferred raw-read path. The MVP cannot evaluate it, so it is not
// advertised.
const AvailabilityRequiresSourceCalculation = "REQUIRES_VERIFIED_SOURCE_CALCULATION"

// DimensionModePreserveAll keeps every non-excluded, non-identity label as a dimension.
const DimensionModePreserveAll = "PRESERVE_ALL_REMAINING_LABELS"

//go:embed data/*.json
var embedded embed.FS

// definitionFiles are the three measurement-dictionary documents.
var definitionFiles = []string{ //nolint:gochecknoglobals // catalog constant
	"cluster-resource.json",
	"node-cluster.json",
	"physical-server.json",
}

// Recipe is one entry of prometheus-mappings.json. Only the fields the layer
// acts on are typed; the rest stay in the source file.
type Recipe struct {
	DefinitionID             string                  `json:"performanceMeasureDefinitionId"`
	Name                     string                  `json:"measurementName"`
	Class                    string                  `json:"measureObjectClass"`
	SourceChannel            string                  `json:"sourceChannel"`
	SourceMetrics            []string                `json:"sourceMetrics"`
	PromQL                   string                  `json:"promql"`
	IdentityLabels           []string                `json:"resourceIdentityLabels"`
	DimensionLabels          []string                `json:"measurementDimensionLabels"`
	DimensionPolicy          *DimensionPolicy        `json:"measurementDimensionPolicy,omitempty"`
	FixedMatchers            map[string]string       `json:"fixedMatchers,omitempty"`
	SourceScopeRequirement   *SourceScopeRequirement `json:"sourceScopeRequirement,omitempty"`
	QueryScopeRequirement    string                  `json:"queryScopeRequirement,omitempty"`
	RecordingRuleRequirement json.RawMessage         `json:"recordingRuleRequirement,omitempty"`
	MeasurementRole          string                  `json:"measurementRole,omitempty"`
	// Availability is the catalog's availability class, e.g. AvailabilityRequiresSourceCalculation.
	Availability string `json:"availability,omitempty"`

	// Fields below are set by overrides, never by the source catalog.

	// SumBy, when set, wraps the rendered query in sum by (SumBy...).
	SumBy []string `json:"-"`
	// Disabled, when non-empty, is the reason the mapping must not be evaluated.
	Disabled string `json:"-"`
}

// DimensionPolicy says how labels beyond the identity become dimensions.
type DimensionPolicy struct {
	Mode       string   `json:"mode"`
	KeepLabels string   `json:"keepLabels,omitempty"`
	Examples   []string `json:"examples,omitempty"`
}

// SourceScopeRequirement says the mapping needs verified runtime matchers for a channel.
type SourceScopeRequirement struct {
	Channel                  string `json:"channel"`
	Status                   string `json:"status,omitempty"`
	OnUnresolved             string `json:"onUnresolved,omitempty"`
	OnNoDistinctChannelLabel string `json:"onNoDistinctChannelLabel,omitempty"`
}

// StandardsValidation records how far a measure dictionary has been validated.
type StandardsValidation struct {
	WG10DictionarySchema string `json:"wg10DictionarySchema"`
	CollectionMethods    string `json:"collectionMethods"`
	Publishable          bool   `json:"publishable"`
}

// MeasureDictionary is the document-level metadata of one definition file.
type MeasureDictionary struct {
	Class                   string              `json:"measureObjectClass"`
	ID                      string              `json:"performanceDictionaryId"`
	Format                  string              `json:"format"`
	Status                  string              `json:"status"`
	StandardsValidation     StandardsValidation `json:"standardsValidation"`
	InventoryResourceTypeID *string             `json:"inventoryResourceTypeId"`
	Source                  json.RawMessage     `json:"source,omitempty"`
	ContentSHA256           string              `json:"contentSha256,omitempty"`
}

// Definition is one O-RAN performance measure definition. Status and
// StandardsValidation are copied from the definition file that contains it.
type Definition struct {
	ID                   string              `json:"performanceMeasureDefinitionId"`
	PerformanceMeasureID int64               `json:"performanceMeasureId,omitempty"`
	Name                 string              `json:"measurementName"`
	Class                string              `json:"measureObjectClass"`
	Description          string              `json:"description"`
	CollectionMethod     *string             `json:"collectionMethod"`
	Unit                 *string             `json:"measurementUnit"`
	Status               string              `json:"-"`
	StandardsValidation  StandardsValidation `json:"-"`
}

// CollectionMethodOrEmpty returns the collection method, or "" when the
// definition declares none.
func (d Definition) CollectionMethodOrEmpty() string {
	if d.CollectionMethod == nil {
		return ""
	}
	return *d.CollectionMethod
}

// UnitOrEmpty returns the unit, or "" when the definition has none.
func (d Definition) UnitOrEmpty() string {
	if d.Unit == nil {
		return ""
	}
	return *d.Unit
}

// NodeLabel returns the mapping's node identity label, or "" for
// cluster-level mappings.
func (m *Recipe) NodeLabel() string {
	return NodeLabel(m.IdentityLabels)
}

// NodeLabel returns the node identity label among identityLabels, or "" when
// none names a node.
func NodeLabel(identityLabels []string) string {
	for _, l := range NodeIdentityLabels {
		if slices.Contains(identityLabels, l) {
			return l
		}
	}
	return ""
}

// Store is the loaded mapping catalog, indexed for lookup.
type Store struct {
	Mappings     []*Recipe
	Definitions  map[string]Definition
	Dictionaries []MeasureDictionary

	byID   map[string]*Recipe
	byName map[[2]string]*Recipe
	// groups maps a measurementGroup to its recipes per measure object class.
	groups map[string]map[string][]*Recipe
}

// Load reads the embedded catalog and applies the reviewed overrides.
func Load() (*Store, error) {
	sub, err := fs.Sub(embedded, "data")
	if err != nil {
		return nil, fmt.Errorf("open embedded catalog: %w", err)
	}
	c, err := LoadFS(sub)
	if err != nil {
		return nil, err
	}
	overrides, err := DefaultOverrides()
	if err != nil {
		return nil, err
	}
	if err := Apply(c, overrides); err != nil {
		return nil, err
	}
	return c, nil
}

// LoadFS reads prometheus-mappings.json and the three definition files from fsys.
func LoadFS(fsys fs.FS) (*Store, error) {
	var mf struct {
		Mappings []*Recipe `json:"mappings"`
	}
	if err := readJSON(fsys, "prometheus-mappings.json", &mf); err != nil {
		return nil, err
	}

	c := &Store{
		Mappings:    mf.Mappings,
		Definitions: map[string]Definition{},
		byID:        map[string]*Recipe{},
		byName:      map[[2]string]*Recipe{},
		groups:      map[string]map[string][]*Recipe{},
	}
	for _, name := range definitionFiles {
		var df struct {
			MeasureDictionary
			Definitions []Definition `json:"performanceMeasureDefinitions"`
		}
		if err := readJSON(fsys, name, &df); err != nil {
			return nil, err
		}
		c.Dictionaries = append(c.Dictionaries, df.MeasureDictionary)
		for _, d := range df.Definitions {
			d.Status = df.Status
			d.StandardsValidation = df.StandardsValidation
			c.Definitions[d.ID] = d
		}
	}

	for _, m := range c.Mappings {
		if _, dup := c.byID[m.DefinitionID]; dup {
			return nil, fmt.Errorf("duplicate mapping for definition %s", m.DefinitionID)
		}
		if _, ok := c.Definitions[m.DefinitionID]; !ok {
			return nil, fmt.Errorf("mapping %s/%s has no definition %s", m.Class, m.Name, m.DefinitionID)
		}
		c.byID[m.DefinitionID] = m
		c.byName[[2]string{m.Class, m.Name}] = m
	}

	if err := c.loadGroups(fsys); err != nil {
		return nil, err
	}

	// Keep iteration deterministic for callers that range over mappings.
	slices.SortFunc(c.Mappings, func(a, b *Recipe) int {
		return cmp.Or(
			strings.Compare(a.Class, b.Class),
			strings.Compare(a.Name, b.Name),
			strings.Compare(a.DefinitionID, b.DefinitionID),
		)
	})

	return c, nil
}

// tierZeroFile names the preinstalled-job measures. It is optional so a
// catalog without preinstalled jobs still loads.
const tierZeroFile = "tier0.json"

// loadGroups reads the measurement groups from tier0.json. Every listed
// measurement must exist in the catalog for its class.
func (c *Store) loadGroups(fsys fs.FS) error {
	var tf struct {
		Group string `json:"measurementGroup"`
		Jobs  []struct {
			Class string   `json:"measureObjectClass"`
			Names []string `json:"measurementNames"`
		} `json:"jobs"`
	}
	if err := readJSON(fsys, tierZeroFile, &tf); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if tf.Group == "" {
		return fmt.Errorf("%s: measurementGroup is empty", tierZeroFile)
	}
	byClass := map[string][]*Recipe{}
	for _, job := range tf.Jobs {
		for _, name := range job.Names {
			m, ok := c.ByName(job.Class, name)
			if !ok {
				return fmt.Errorf("%s: no mapping %s/%s", tierZeroFile, job.Class, name)
			}
			byClass[job.Class] = append(byClass[job.Class], m)
		}
	}
	c.groups[tf.Group] = byClass
	return nil
}

// Group returns the recipes of measurementGroup, per measure object class.
func (c *Store) Group(name string) (map[string][]*Recipe, bool) {
	g, ok := c.groups[name]
	return g, ok
}

// ByID returns the mapping for a performance measure definition ID.
func (c *Store) ByID(id string) (*Recipe, bool) {
	m, ok := c.byID[id]
	return m, ok
}

// ByName returns the mapping for a measure object class and measurement name.
func (c *Store) ByName(class, name string) (*Recipe, bool) {
	m, ok := c.byName[[2]string{class, name}]
	return m, ok
}

// Unit returns the measurement unit of the mapping's definition, or "".
func (c *Store) Unit(m *Recipe) string {
	return c.Definitions[m.DefinitionID].UnitOrEmpty()
}

// Classes returns the distinct measure object classes in the catalog, sorted.
func (c *Store) Classes() []string {
	set := map[string]struct{}{}
	for _, m := range c.Mappings {
		set[m.Class] = struct{}{}
	}
	return slices.Sorted(maps.Keys(set))
}

func readJSON(fsys fs.FS, name string, v any) error {
	b, err := fs.ReadFile(fsys, path.Clean(name))
	if err != nil {
		return fmt.Errorf("read %s: %w", name, err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("parse %s: %w", name, err)
	}
	return nil
}
