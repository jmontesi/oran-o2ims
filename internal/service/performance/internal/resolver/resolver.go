/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// DefaultTTL is how long a Resolver reuses inventory lists.
const DefaultTTL = 60 * time.Second

// ErrAmbiguous means a name matched more than one inventory object, so the
// name join is unsafe for that identity.
var ErrAmbiguous = errors.New("ambiguous inventory match")

// ClusterIDLabel is the forwarding label ACM copies from the ManagedCluster's
// clusterID label. The cluster server uses the same value as the NodeCluster
// ID, so it cross-checks the name join when a series carries it.
const ClusterIDLabel = "clusterID"

// NodeCluster is the part of an O2IMS NodeCluster the resolver uses.
type NodeCluster struct {
	ID                 string
	Name               string
	TypeID             string
	ClusterResourceIDs []string
	// Hub marks the ACM hub. It collects the Ironic series for physical
	// servers but is never itself a NodeCluster reporting target.
	Hub bool
}

// ClusterResource is the part of an O2IMS ClusterResource the resolver uses.
type ClusterResource struct {
	ID         string
	Name       string
	TypeID     string
	ResourceID string
}

// ResourcePool is the part of an O2IMS ResourcePool the resolver uses.
type ResourcePool struct {
	ID string
}

// Resource is the part of an O2IMS inventory Resource the resolver uses. Name
// carries the API's description field, because the resource API exposes no
// name.
type Resource struct {
	ID     string
	TypeID string
	Name   string
}

// Lister is the inventory API the Resolver reads. The Resolver calls
// NodeClusters, ClusterResources and ResourcePools concurrently.
type Lister interface {
	NodeClusters(ctx context.Context) ([]NodeCluster, error)
	ClusterResources(ctx context.Context) ([]ClusterResource, error)
	ResourcePools(ctx context.Context) ([]ResourcePool, error)
	Resources(ctx context.Context, resourcePoolID string) ([]Resource, error)
}

// BareMetalHostLookup maps an inventory resource to the Thanos node_name label
// value "<namespace>~<BareMetalHost name>". resourceID is the inventory
// resource's stable identity (the hardware manager uses the BareMetalHost UID),
// so a hub-backed reader can distinguish hosts whose description is absent or
// shared. description is the resource's optional annotation. It exists so a
// hub-backed reader can replace the description-based default without touching
// the resolver.
type BareMetalHostLookup interface {
	NodeName(resourceID, description string) (string, bool)
}

// DescriptionBareMetalHosts treats the resource description as the node_name
// label. The hardware collector copies the hardware manager's description, so
// verify against a live hub before relying on it; a hub-backed implementation
// replaces this when the description is only the BareMetalHost name. It ignores
// resourceID, which the interface carries for that replacement.
type DescriptionBareMetalHosts struct{}

// NodeName returns the description verbatim when it is non-empty.
func (DescriptionBareMetalHosts) NodeName(_, description string) (string, bool) {
	if description == "" {
		return "", false
	}
	return description, true
}

// OwningObject identifies the single O2IMS object that owns a measured series:
// its objectClass FQN, its objectId, and its objectTypeId.
type OwningObject struct {
	ObjectClass  string
	ObjectID     string
	ObjectTypeID string
}

// Resolver maps scope criteria to label matchers and series identities to the
// owning object. It is safe for concurrent use; each call holds the lock while
// it reads or refreshes its cached lists.
type Resolver struct {
	Lister         Lister
	BareMetalHosts BareMetalHostLookup
	// TTL is how long lists are reused. Zero means DefaultTTL.
	TTL time.Duration
	// Now returns the current time. Nil means time.Now.
	Now func() time.Time

	mu   sync.Mutex
	snap *snapshot
}

type snapshot struct {
	at               time.Time
	nodeClusters     []NodeCluster
	clusterResources []ClusterResource
	pools            []ResourcePool
	resources        map[string][]Resource
}

// Resolve expands criteria to the label values a query must be bounded to. It
// never returns an error for a scope that matches nothing: the result is an
// empty Scope, which the caller must treat as "no query", not as unbounded.
func (r *Resolver) Resolve(ctx context.Context, c ScopeCriteria) (Scope, error) {
	members, err := r.selectMembers(ctx, c)
	if err != nil {
		return Scope{}, err
	}
	return scopeOf(members), nil
}

// selectMembers refreshes the cached lists and enumerates the objects c selects.
func (r *Resolver) selectMembers(ctx context.Context, c ScopeCriteria) ([]member, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	snap, err := r.refresh(ctx)
	if err != nil {
		return nil, err
	}
	return r.members(ctx, snap, c)
}

// ResolveIdentity maps a returned series identity to the single O2IMS object
// that owns it. cluster is the series' "cluster" label; node is "instance" or
// "node"; the physical-server layer uses node_name. A clusterID label, when
// present, must equal the joined NodeCluster's ID; hub recording-rule series
// lack it and join by name alone. ok is false when the identity matches
// nothing.
func (r *Resolver) ResolveIdentity(ctx context.Context, class string, identity map[string]string) (OwningObject, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	snap, err := r.refresh(ctx)
	if err != nil {
		return OwningObject{}, false, err
	}

	switch class {
	case pmdictionary.ClassNodeCluster:
		nc, ok := findSeriesNodeCluster(snap, identity)
		if !ok {
			return OwningObject{}, false, nil
		}
		return OwningObject{ObjectClass: pmdictionary.ClassNodeCluster, ObjectID: nc.ID, ObjectTypeID: nc.TypeID}, true, nil

	case pmdictionary.ClassClusterResource:
		return resolveClusterResourceIdentity(snap, identity)

	case pmdictionary.ClassResource:
		return r.resolveResourceIdentity(ctx, snap, identity)

	default:
		return OwningObject{}, false, fmt.Errorf("unknown objectClass %q", class)
	}
}

// member is one inventory object that scope criteria select, with the label
// values its series carry.
type member struct {
	owner OwningObject
	// collecting is the Thanos cluster label of the cluster that collects the
	// object's series: the object's own cluster, or the hub for Ironic series.
	collecting string
	// provisioned is the NodeCluster the object belongs to or is hosted by,
	// or nil when it has none.
	provisioned *NodeCluster
	// node is the ClusterResource name, for the node layer.
	node string
	// server is the node_name value, for the hardware layer.
	server string
	// clusterResourceID and resourceID are the hosting references, when known.
	clusterResourceID string
	resourceID        string
}

// members enumerates the objects c selects. Objects whose series no cluster
// collects are left out, since no bounded query can reach them.
func (r *Resolver) members(ctx context.Context, snap *snapshot, c ScopeCriteria) ([]member, error) {
	switch c.ObjectClass {
	case pmdictionary.ClassNodeCluster:
		return nodeClusterMembers(snap, c), nil
	case pmdictionary.ClassClusterResource:
		return clusterResourceMembers(snap, c), nil
	case pmdictionary.ClassResource:
		return r.resourceMembers(ctx, snap, c)
	default:
		return nil, fmt.Errorf("unknown objectClass %q", c.ObjectClass)
	}
}

func nodeClusterMembers(snap *snapshot, c ScopeCriteria) []member {
	var out []member
	for i := range snap.nodeClusters {
		nc := &snap.nodeClusters[i]
		if nc.Hub ||
			(c.NodeClusterID != "" && nc.ID != c.NodeClusterID) ||
			(c.NodeClusterTypeID != "" && nc.TypeID != c.NodeClusterTypeID) {
			continue
		}
		out = append(out, member{
			owner:      OwningObject{ObjectClass: pmdictionary.ClassNodeCluster, ObjectID: nc.ID, ObjectTypeID: nc.TypeID},
			collecting: nc.Name, provisioned: nc,
		})
	}
	return out
}

func clusterResourceMembers(snap *snapshot, c ScopeCriteria) []member {
	var out []member
	for _, cr := range snap.clusterResources {
		if (c.ClusterResourceID != "" && cr.ID != c.ClusterResourceID) ||
			(c.ClusterResourceTypeID != "" && cr.TypeID != c.ClusterResourceTypeID) {
			continue
		}
		nc, ok := findNodeClusterForResource(snap, cr.ID)
		if !ok || nc.Hub ||
			(c.NodeClusterID != "" && nc.ID != c.NodeClusterID) ||
			(c.NodeClusterTypeID != "" && nc.TypeID != c.NodeClusterTypeID) {
			continue
		}
		out = append(out, member{
			owner:      OwningObject{ObjectClass: pmdictionary.ClassClusterResource, ObjectID: cr.ID, ObjectTypeID: cr.TypeID},
			collecting: nc.Name, provisioned: &nc, node: cr.Name,
			clusterResourceID: cr.ID, resourceID: cr.ResourceID,
		})
	}
	return out
}

// resourceMembers selects physical servers. Their Ironic series are collected
// on the hub, so the hub's name is the cluster matcher; the hosting
// NodeCluster, when the server runs one, is only recorded.
func (r *Resolver) resourceMembers(ctx context.Context, snap *snapshot, c ScopeCriteria) ([]member, error) {
	hub, ok := findHub(snap)
	if !ok {
		return nil, nil
	}
	var out []member
	for _, pool := range poolIDs(snap, c.ResourcePoolID) {
		resources, err := r.resources(ctx, snap, pool)
		if err != nil {
			return nil, err
		}
		for _, res := range resources {
			if (c.ResourceID != "" && res.ID != c.ResourceID) ||
				(c.ResourceTypeID != "" && res.TypeID != c.ResourceTypeID) {
				continue
			}
			// A server without a verified node_name cannot be bounded; a
			// hub-only query would attribute every host's series.
			nodeName, ok := r.BareMetalHosts.NodeName(res.ID, res.Name)
			if !ok {
				continue
			}
			m := member{
				owner:      OwningObject{ObjectClass: pmdictionary.ClassResource, ObjectID: res.ID, ObjectTypeID: res.TypeID},
				collecting: hub.Name, server: nodeName, resourceID: res.ID,
			}
			// Walk the ClusterResource.ResourceID hosting edge; the hardware
			// layer shares no Prometheus label with the OS layer.
			if cr, ok := findClusterResourceForResource(snap, res.ID); ok {
				m.clusterResourceID = cr.ID
				if nc, ok := findNodeClusterForResource(snap, cr.ID); ok && !nc.Hub {
					m.provisioned = &nc
				}
			}
			out = append(out, m)
		}
	}
	return out, nil
}

// scopeOf aggregates members into the label values a query is bounded to.
func scopeOf(members []member) Scope {
	var clusters, servers []string
	nodes := map[string][]string{}
	for _, m := range members {
		clusters = append(clusters, m.collecting)
		if m.node != "" {
			// instance is the node FQDN (ClusterResource.Name); node may be
			// the short hostname, so accept both forms.
			nodes["instance"] = append(nodes["instance"], m.node)
			nodes["node"] = append(nodes["node"], nodeNameForms(m.node)...)
		}
		if m.server != "" {
			servers = append(servers, m.server)
		}
	}
	for label, values := range nodes {
		nodes[label] = compactSorted(values)
	}
	if len(nodes) == 0 {
		nodes = nil
	}
	return Scope{Clusters: compactSorted(clusters), Nodes: nodes, Servers: compactSorted(servers)}
}

func resolveClusterResourceIdentity(snap *snapshot, identity map[string]string) (OwningObject, bool, error) {
	node := identity["instance"]
	if node == "" {
		node = identity["node"]
	}
	nc, ok := findSeriesNodeCluster(snap, identity)
	if !ok {
		return OwningObject{}, false, nil
	}
	var match *ClusterResource
	for i := range snap.clusterResources {
		cr := &snap.clusterResources[i]
		if !slices.Contains(nc.ClusterResourceIDs, cr.ID) || !matchesNode(cr.Name, node) {
			continue
		}
		if match != nil {
			return OwningObject{}, false, fmt.Errorf("%w: node %q in cluster %q", ErrAmbiguous, node, nc.Name)
		}
		match = cr
	}
	if match == nil {
		return OwningObject{}, false, nil
	}
	return OwningObject{ObjectClass: pmdictionary.ClassClusterResource, ObjectID: match.ID, ObjectTypeID: match.TypeID}, true, nil
}

func (r *Resolver) resolveResourceIdentity(ctx context.Context, snap *snapshot, identity map[string]string) (OwningObject, bool, error) {
	nodeName := identity[pmdictionary.PhysicalServerIdentityLabel]
	if nodeName == "" {
		return OwningObject{}, false, nil
	}
	for _, pool := range poolIDs(snap, "") {
		resources, err := r.resources(ctx, snap, pool)
		if err != nil {
			return OwningObject{}, false, err
		}
		for _, res := range resources {
			if got, ok := r.BareMetalHosts.NodeName(res.ID, res.Name); ok && got == nodeName {
				return OwningObject{ObjectClass: pmdictionary.ClassResource, ObjectID: res.ID, ObjectTypeID: res.TypeID}, true, nil
			}
		}
	}
	return OwningObject{}, false, nil
}

// refresh returns the cached lists, replacing them when the TTL has elapsed.
// The caller must hold r.mu.
func (r *Resolver) refresh(ctx context.Context) (*snapshot, error) {
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	if r.snap != nil && now.Sub(r.snap.at) < r.ttl() {
		return r.snap, nil
	}

	// The three lists are independent, so fetch them concurrently.
	var (
		nodeClusters     []NodeCluster
		clusterResources []ClusterResource
		pools            []ResourcePool
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		if nodeClusters, err = r.Lister.NodeClusters(gctx); err != nil {
			return fmt.Errorf("list node clusters: %w", err)
		}
		return nil
	})
	g.Go(func() (err error) {
		if clusterResources, err = r.Lister.ClusterResources(gctx); err != nil {
			return fmt.Errorf("list cluster resources: %w", err)
		}
		return nil
	})
	g.Go(func() (err error) {
		if pools, err = r.Lister.ResourcePools(gctx); err != nil {
			return fmt.Errorf("list resource pools: %w", err)
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		return nil, err //nolint:wrapcheck // each goroutine wraps its own error
	}

	r.snap = &snapshot{
		at:               now,
		nodeClusters:     nodeClusters,
		clusterResources: clusterResources,
		pools:            pools,
		resources:        map[string][]Resource{},
	}
	return r.snap, nil
}

// resources returns one pool's resources, caching them in the snapshot. The
// caller must hold r.mu.
func (r *Resolver) resources(ctx context.Context, snap *snapshot, poolID string) ([]Resource, error) {
	if got, ok := snap.resources[poolID]; ok {
		return got, nil
	}
	resources, err := r.Lister.Resources(ctx, poolID)
	if err != nil {
		return nil, fmt.Errorf("list resources for pool %s: %w", poolID, err)
	}
	snap.resources[poolID] = resources
	return resources, nil
}

func (r *Resolver) ttl() time.Duration {
	if r.TTL <= 0 {
		return DefaultTTL
	}
	return r.TTL
}

func poolIDs(snap *snapshot, want string) []string {
	if want != "" {
		return []string{want}
	}
	ids := make([]string, 0, len(snap.pools))
	for _, p := range snap.pools {
		ids = append(ids, p.ID)
	}
	return ids
}

func findNodeClusterByName(snap *snapshot, name string) (NodeCluster, bool) {
	for _, nc := range snap.nodeClusters {
		if nc.Name == name {
			return nc, true
		}
	}
	return NodeCluster{}, false
}

// findSeriesNodeCluster joins a series to its NodeCluster by the cluster
// label, then rejects the join when a clusterID label names another cluster.
func findSeriesNodeCluster(snap *snapshot, identity map[string]string) (NodeCluster, bool) {
	nc, ok := findNodeClusterByName(snap, identity["cluster"])
	if !ok {
		return NodeCluster{}, false
	}
	if id := identity[ClusterIDLabel]; id != "" && id != nc.ID {
		return NodeCluster{}, false
	}
	return nc, true
}

// findHub returns the hub NodeCluster, which collects the Ironic series.
func findHub(snap *snapshot) (NodeCluster, bool) {
	for _, nc := range snap.nodeClusters {
		if nc.Hub {
			return nc, true
		}
	}
	return NodeCluster{}, false
}

func findNodeClusterForResource(snap *snapshot, clusterResourceID string) (NodeCluster, bool) {
	for _, nc := range snap.nodeClusters {
		if slices.Contains(nc.ClusterResourceIDs, clusterResourceID) {
			return nc, true
		}
	}
	return NodeCluster{}, false
}

func findClusterResourceForResource(snap *snapshot, resourceID string) (ClusterResource, bool) {
	for _, cr := range snap.clusterResources {
		if cr.ResourceID == resourceID {
			return cr, true
		}
	}
	return ClusterResource{}, false
}

// nodeNameForms returns the names a node identity may carry: the FQDN
// (ClusterResource.Name) and, when it differs, the short hostname before the
// first dot. kube-state-metrics uses "node" with the short name while
// node-exporter uses "instance" with the FQDN.
func nodeNameForms(name string) []string {
	if name == "" {
		return nil
	}
	short, _, _ := strings.Cut(name, ".")
	if short == "" || short == name {
		return []string{name}
	}
	return []string{short, name}
}

// matchesNode reports whether a series node value names the ClusterResource.
func matchesNode(clusterResourceName, node string) bool {
	return node != "" && slices.Contains(nodeNameForms(clusterResourceName), node)
}

// MatchesNodeName reports whether node is a form the ClusterResource named name
// may carry: the FQDN itself or, when different, the short hostname before the
// first dot. It lets a caller outside this package attribute a series to a
// target by the node label the target was built with.
func MatchesNodeName(name, node string) bool {
	return matchesNode(name, node)
}
