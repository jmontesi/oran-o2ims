/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"context"
	"fmt"
	"net/http"

	"github.com/google/uuid"

	ctlrutils "github.com/openshift-kni/oran-o2ims/internal/controllers/utils"
	clusterserverapi "github.com/openshift-kni/oran-o2ims/internal/service/common/clients/clusterserver/generated"
	resourceserverapi "github.com/openshift-kni/oran-o2ims/internal/service/common/clients/resourceserver/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// ClientLister adapts the shared cluster and resource server clients to Lister.
// Both clients are the generated ClientWithResponses from common/clients, so
// one service can read another's inventory without a service-specific client.
type ClientLister struct {
	ClusterClient  *clusterserverapi.ClientWithResponses
	ResourceClient *resourceserverapi.ClientWithResponses
}

// NodeClusters lists every NodeCluster.
func (l *ClientLister) NodeClusters(ctx context.Context) ([]NodeCluster, error) {
	resp, err := l.ClusterClient.GetNodeClustersWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get node clusters: %w", err)
	}
	if resp.JSON200 == nil {
		return nil, fmt.Errorf("get node clusters: status %d", statusCode(resp.HTTPResponse))
	}
	out := make([]NodeCluster, 0, len(*resp.JSON200))
	for _, nc := range *resp.JSON200 {
		ids := make([]string, len(nc.ClusterResourceIds))
		for i, id := range nc.ClusterResourceIds {
			ids[i] = id.String()
		}
		out = append(out, NodeCluster{
			ID:                 nc.NodeClusterId.String(),
			Name:               nc.Name,
			TypeID:             nc.NodeClusterTypeId.String(),
			ClusterResourceIDs: ids,
			Hub:                nc.Extensions != nil && isHub(*nc.Extensions),
		})
	}
	return out, nil
}

// isHub reports whether a NodeCluster's extensions mark it as the hub.
func isHub(extensions map[string]any) bool {
	model, _ := extensions[ctlrutils.ClusterModelExtension].(string)
	return model == ctlrutils.ClusterModelHubCluster
}

// ClusterResources lists every ClusterResource.
func (l *ClientLister) ClusterResources(ctx context.Context) ([]ClusterResource, error) {
	resp, err := l.ClusterClient.GetClusterResourcesWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get cluster resources: %w", err)
	}
	if resp.JSON200 == nil {
		return nil, fmt.Errorf("get cluster resources: status %d", statusCode(resp.HTTPResponse))
	}
	out := make([]ClusterResource, 0, len(*resp.JSON200))
	for _, cr := range *resp.JSON200 {
		// resourceId is set only for nodes hardware-provisioned by O-Cloud
		// Manager; the generated type decodes an absent value as uuid.Nil.
		resourceID := ""
		if cr.ResourceId != uuid.Nil {
			resourceID = cr.ResourceId.String()
		}
		out = append(out, ClusterResource{
			ID:         cr.ClusterResourceId.String(),
			Name:       cr.Name,
			TypeID:     cr.ClusterResourceTypeId.String(),
			ResourceID: resourceID,
		})
	}
	return out, nil
}

// ResourcePools lists every inventory ResourcePool.
func (l *ClientLister) ResourcePools(ctx context.Context) ([]ResourcePool, error) {
	resp, err := l.ResourceClient.GetResourcePoolsWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get resource pools: %w", err)
	}
	if resp.JSON200 == nil {
		return nil, fmt.Errorf("get resource pools: status %d", statusCode(resp.HTTPResponse))
	}
	out := make([]ResourcePool, 0, len(*resp.JSON200))
	for _, pool := range *resp.JSON200 {
		out = append(out, ResourcePool{ID: pool.ResourcePoolId.String()})
	}
	return out, nil
}

// Resources lists the inventory Resources of one pool.
func (l *ClientLister) Resources(ctx context.Context, resourcePoolID string) ([]Resource, error) {
	poolID, err := uuid.Parse(resourcePoolID)
	if err != nil {
		return nil, fmt.Errorf("parse resource pool id %q: %w", resourcePoolID, err)
	}
	resp, err := l.ResourceClient.GetResourcesWithResponse(ctx, poolID, nil)
	if err != nil {
		return nil, fmt.Errorf("get resources for pool %s: %w", resourcePoolID, err)
	}
	if resp.JSON200 == nil {
		return nil, fmt.Errorf("get resources for pool %s: status %d", resourcePoolID, statusCode(resp.HTTPResponse))
	}
	out := make([]Resource, 0, len(*resp.JSON200))
	for _, res := range *resp.JSON200 {
		out = append(out, Resource{
			ID:     res.ResourceId.String(),
			TypeID: res.ResourceTypeId.String(),
			Name:   res.Description,
		})
	}
	return out, nil
}

func statusCode(resp *http.Response) int {
	if resp == nil {
		return 0
	}
	return resp.StatusCode
}

// ClientTypeLister adapts the shared cluster and resource server clients to
// pmdictionary.TypeLister. Each server owns the types of its own layer, so
// together they enumerate every qualified inventory type a performance
// dictionary must be published for.
type ClientTypeLister struct {
	ClusterClient  *clusterserverapi.ClientWithResponses
	ResourceClient *resourceserverapi.ClientWithResponses
}

var _ pmdictionary.TypeLister = (*ClientTypeLister)(nil)

// ObjectTypes lists every NodeClusterType, ClusterResourceType and ResourceType.
func (l *ClientTypeLister) ObjectTypes(ctx context.Context) ([]pmdictionary.ObjectType, error) {
	ncResp, err := l.ClusterClient.GetNodeClusterTypesWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get node cluster types: %w", err)
	}
	if ncResp.JSON200 == nil {
		return nil, fmt.Errorf("get node cluster types: status %d", statusCode(ncResp.HTTPResponse))
	}
	crResp, err := l.ClusterClient.GetClusterResourceTypesWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get cluster resource types: %w", err)
	}
	if crResp.JSON200 == nil {
		return nil, fmt.Errorf("get cluster resource types: status %d", statusCode(crResp.HTTPResponse))
	}
	rtResp, err := l.ResourceClient.GetResourceTypesWithResponse(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("get resource types: %w", err)
	}
	if rtResp.JSON200 == nil {
		return nil, fmt.Errorf("get resource types: status %d", statusCode(rtResp.HTTPResponse))
	}

	out := make([]pmdictionary.ObjectType, 0, len(*ncResp.JSON200)+len(*crResp.JSON200)+len(*rtResp.JSON200))
	for _, t := range *ncResp.JSON200 {
		out = append(out, pmdictionary.ObjectType{Class: pmdictionary.ClassNodeCluster, TypeID: t.NodeClusterTypeId})
	}
	for _, t := range *crResp.JSON200 {
		out = append(out, pmdictionary.ObjectType{Class: pmdictionary.ClassClusterResource, TypeID: t.ClusterResourceTypeId})
	}
	for _, t := range *rtResp.JSON200 {
		out = append(out, pmdictionary.ObjectType{Class: pmdictionary.ClassResource, TypeID: t.ResourceTypeId})
	}
	return out, nil
}
