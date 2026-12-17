/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/types"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// TargetResolver implements ScopeResolver over a Resolver: it returns one
// Target per inventory object that the criteria select.
type TargetResolver struct {
	Resolver *Resolver
}

var _ ScopeResolver = TargetResolver{}

// Resolve implements ScopeResolver. The entry's measure object class picks the
// layer. When the criteria name a different objectClass, the entry measures
// nothing in that scope, so the result is empty. A nil criteria selects every
// object of the entry's class.
func (t TargetResolver) Resolve(ctx context.Context, criteria *pm.ResourceScopeCriteria, entry pmdictionary.Entry) ([]Target, error) {
	class := string(entry.Definition.MeasureObjectClass)
	if criteria != nil && criteria.ObjectClass != nil && string(*criteria.ObjectClass) != class {
		return nil, nil
	}
	return t.Resolver.Targets(ctx, scopeCriteria(criteria, class), pmdictionary.NodeLabel(entry.Mapping.ResourceIdentityLabels))
}

// Targets returns one Target per object c selects. nodeLabel is the recipe's
// node identity label ("instance" or "node"), or "" for a cluster-level recipe.
//
// Matchers hold literal values, so a node target carries the ClusterResource
// name. When a source reports the short hostname under "node", the bounded
// Scope from Resolve still matches it; Targets alone does not.
func (r *Resolver) Targets(ctx context.Context, c ScopeCriteria, nodeLabel string) ([]Target, error) {
	members, err := r.selectMembers(ctx, c)
	if err != nil {
		return nil, err
	}
	targets := make([]Target, 0, len(members))
	for _, m := range members {
		t, err := m.target(nodeLabel)
		if err != nil {
			return nil, err
		}
		targets = append(targets, t)
	}
	return targets, nil
}

func (m member) target(nodeLabel string) (Target, error) {
	objectID, err := parseID("objectId", m.owner.ObjectID)
	if err != nil {
		return Target{}, err
	}
	typeID, err := parseID("objectTypeId", m.owner.ObjectTypeID)
	if err != nil {
		return Target{}, err
	}
	t := Target{
		Object: pm.MeasuredResource{
			ObjectClass:  pm.ObjectClass(m.owner.ObjectClass),
			ObjectId:     objectID,
			ObjectTypeId: typeID,
		},
		CollectingCluster: m.collecting,
		Matchers:          map[string]string{"cluster": m.collecting},
	}
	if m.provisioned != nil {
		if t.ProvisionedClusterID, err = parseID("nodeClusterId", m.provisioned.ID); err != nil {
			return Target{}, err
		}
	}
	if err := setOptionalID(&t.ClusterResourceID, "clusterResourceId", m.clusterResourceID); err != nil {
		return Target{}, err
	}
	if err := setOptionalID(&t.PhysicalResourceID, "resourceId", m.resourceID); err != nil {
		return Target{}, err
	}
	if m.node != "" && nodeLabel != "" {
		t.Matchers[nodeLabel] = m.node
	}
	if m.server != "" {
		t.Matchers[pmdictionary.PhysicalServerIdentityLabel] = m.server
		t.BareMetalHost = bareMetalHost(m.server)
	}
	return t, nil
}

// scopeCriteria converts the API criteria to ScopeCriteria for class.
func scopeCriteria(c *pm.ResourceScopeCriteria, class string) ScopeCriteria {
	out := ScopeCriteria{ObjectClass: class}
	if c == nil {
		return out
	}
	out.ResourceTypeID = idString(c.ResourceTypeId)
	out.ResourceID = idString(c.ResourceId)
	out.ResourcePoolID = idString(c.ResourcePoolId)
	out.ClusterResourceTypeID = idString(c.ClusterResourceTypeId)
	out.ClusterResourceID = idString(c.ClusterResourceId)
	out.NodeClusterTypeID = idString(c.NodeClusterTypeId)
	out.NodeClusterID = idString(c.NodeClusterId)
	return out
}

func idString(id *uuid.UUID) string {
	if id == nil {
		return ""
	}
	return id.String()
}

func parseID(field, id string) (uuid.UUID, error) {
	u, err := uuid.Parse(id)
	if err != nil {
		return uuid.Nil, fmt.Errorf("inventory %s %q is not a UUID: %w", field, id, err)
	}
	return u, nil
}

// setOptionalID parses id into *dst, leaving *dst nil when id is empty.
func setOptionalID(dst **uuid.UUID, field, id string) error {
	if id == "" {
		return nil
	}
	u, err := parseID(field, id)
	if err != nil {
		return err
	}
	*dst = &u
	return nil
}

// bareMetalHost splits a node_name value, "<namespace>~<name>", into the
// BareMetalHost it names, or returns nil when the value has another form.
func bareMetalHost(nodeName string) *types.NamespacedName {
	ns, name, ok := strings.Cut(nodeName, "~")
	if !ok || ns == "" || name == "" {
		return nil
	}
	return &types.NamespacedName{Namespace: ns, Name: name}
}
