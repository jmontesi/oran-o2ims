/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package resolver maps O-Cloud inventory identities to bounded Thanos scopes.
package resolver

import (
	"context"

	"github.com/google/uuid"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"k8s.io/apimachinery/pkg/types"
)

// Target selects one measured object for one recipe. Matchers are literal
// label values (including the exact collecting cluster), escaped at query time.
type Target struct {
	Object               pm.MeasuredResource
	CollectingCluster    string
	ProvisionedClusterID uuid.UUID
	Matchers             map[string]string
	// Hosting references connect host-OS series to the provisioned physical server.
	ClusterResourceID  *uuid.UUID
	PhysicalResourceID *uuid.UUID
	// BareMetalHost identifies the namespace/name used in Ironic's node_name label.
	BareMetalHost *types.NamespacedName
}

// ScopeResolver enumerates provisioned entities through the shared cluster and
// resource clients. The hub can collect Ironic series for a physical Resource,
// but is never itself a NodeCluster reporting target. Resolve a host-OS overlap
// only through ClusterResource.ResourceID. An empty result means no query.
type ScopeResolver interface {
	Resolve(ctx context.Context, criteria *pm.ResourceScopeCriteria, entry pmdictionary.Entry) ([]Target, error)
}
