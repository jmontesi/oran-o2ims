/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// ErrEmptyScope means the scope resolved to nothing, so no query may be issued.
var ErrEmptyScope = errors.New("empty resolved scope")

// ScopeCriteria key names, as they appear in a job's resourceScopeCriteria.
const (
	KeyObjectClass           = "objectClass"
	KeyResourceTypeID        = "resourceTypeId"
	KeyResourceID            = "resourceId"
	KeyResourcePoolID        = "resourcePoolId"
	KeyClusterResourceTypeID = "clusterResourceTypeId"
	KeyClusterResourceID     = "clusterResourceId"
	KeyNodeClusterTypeID     = "nodeClusterTypeId"
	KeyNodeClusterID         = "nodeClusterId"
)

// ScopeCriteria is a set of key/value filters. objectClass (a fully qualified
// name) selects the owning layer; the matching UUID keys narrow it. An omitted
// id means every instance of that objectClass.
type ScopeCriteria struct {
	ObjectClass           string
	ResourceTypeID        string
	ResourceID            string
	ResourcePoolID        string
	ClusterResourceTypeID string
	ClusterResourceID     string
	NodeClusterTypeID     string
	NodeClusterID         string
}

// ParseScopeCriteria reads a resourceScopeCriteria map. It rejects an unknown
// objectClass or an unknown key so a typo fails loudly instead of widening the scope.
func ParseScopeCriteria(kv map[string]string) (ScopeCriteria, error) {
	var c ScopeCriteria
	for k, v := range kv {
		switch k {
		case KeyObjectClass:
			c.ObjectClass = v
		case KeyResourceTypeID:
			c.ResourceTypeID = v
		case KeyResourceID:
			c.ResourceID = v
		case KeyResourcePoolID:
			c.ResourcePoolID = v
		case KeyClusterResourceTypeID:
			c.ClusterResourceTypeID = v
		case KeyClusterResourceID:
			c.ClusterResourceID = v
		case KeyNodeClusterTypeID:
			c.NodeClusterTypeID = v
		case KeyNodeClusterID:
			c.NodeClusterID = v
		default:
			return ScopeCriteria{}, fmt.Errorf("unknown resourceScopeCriteria key %q", k)
		}
	}
	switch c.ObjectClass {
	case pmdictionary.ClassNodeCluster, pmdictionary.ClassClusterResource, pmdictionary.ClassResource:
	default:
		return ScopeCriteria{}, fmt.Errorf("unknown objectClass %q", c.ObjectClass)
	}
	return c, nil
}

// Scope is the resolved set of label values a query must be bounded to.
// Servers holds node_name values for the hardware layer. Nodes maps a node
// identity label ("instance" or "node") to the values that label may carry:
// "instance" is the node FQDN, while "node" may be the short hostname.
type Scope struct {
	Clusters []string
	Nodes    map[string][]string
	Servers  []string
}

// Empty reports whether the scope resolves to no cluster, so no query may be issued.
func (s Scope) Empty() bool {
	return len(s.Clusters) == 0
}

// Matchers renders the label matchers for m, without surrounding braces.
// Every query is bounded to at least one cluster. For a physical-server
// mapping the servers become node_name matchers; for a node mapping the nodes
// use the mapping's own identity label.
func (s Scope) Matchers(m *pmdictionary.Recipe) (string, error) {
	clusters := compactSorted(s.Clusters)
	if len(clusters) == 0 {
		return "", ErrEmptyScope
	}
	parts := []string{MatchAny("cluster", clusters)}

	if m.Class == pmdictionary.ClassResource {
		servers := compactSorted(s.Servers)
		if len(servers) == 0 {
			// A physical-server measure must be narrowed to verified BareMetalHost
			// identities; a cluster-only query would attribute every host's series.
			return "", ErrEmptyScope
		}
		parts = append(parts, MatchAny(pmdictionary.PhysicalServerIdentityLabel, servers))
		return strings.Join(parts, ","), nil
	}

	if label := m.NodeLabel(); label != "" {
		if nodes := compactSorted(s.Nodes[label]); len(nodes) > 0 {
			parts = append(parts, MatchAny(label, nodes))
		}
	}
	return strings.Join(parts, ","), nil
}

// MatchAny returns a matcher for label equal to any of values: an exact match
// for one value, an anchored regex alternation of the escaped values otherwise.
// values must not be empty.
func MatchAny(label string, values []string) string {
	if len(values) == 1 {
		return fmt.Sprintf("%s=%s", label, Quote(values[0]))
	}
	alts := make([]string, len(values))
	for i, v := range values {
		alts[i] = regexp.QuoteMeta(v)
	}
	return fmt.Sprintf("%s=~%s", label, Quote(strings.Join(alts, "|")))
}

// promqlEscaper escapes a value for a double-quoted PromQL string literal.
var promqlEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`) //nolint:gochecknoglobals // immutable, safe for concurrent use

// Quote returns s as a double-quoted PromQL string literal.
func Quote(s string) string {
	return `"` + promqlEscaper.Replace(s) + `"`
}

func compactSorted(values []string) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v != "" {
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}
