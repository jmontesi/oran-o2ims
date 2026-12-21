/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package api_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

// Supply only external inventory and allowlist data. Selection, type expansion,
// scope resolution, the strict HTTP bindings and the middleware are real.
type nodeInventory struct {
	resolver.Lister
	nodeID, typeID, clusterID uuid.UUID
}

func (n nodeInventory) Allowlist(context.Context) (pmdictionary.Allowlist, error) {
	return pmdictionary.Allowlist{pmdictionary.ChannelMetricsList: {"instance:node_cpu_utilisation:rate1m": {}}}, nil
}

func (n nodeInventory) ObjectTypes(context.Context) ([]pmdictionary.ObjectType, error) {
	return []pmdictionary.ObjectType{{Class: pmdictionary.ClassClusterResource, TypeID: n.typeID}}, nil
}

func (n nodeInventory) NodeClusters(context.Context) ([]resolver.NodeCluster, error) {
	return []resolver.NodeCluster{{ID: n.clusterID.String(), Name: "spoke", ClusterResourceIDs: []string{n.nodeID.String()}}}, nil
}

func (n nodeInventory) ClusterResources(context.Context) ([]resolver.ClusterResource, error) {
	return []resolver.ClusterResource{{ID: n.nodeID.String(), TypeID: n.typeID.String(), Name: "worker"}}, nil
}

func (n nodeInventory) ResourcePools(context.Context) ([]resolver.ResourcePool, error) {
	return nil, nil
}

func TestNodeCPUJob(t *testing.T) {
	store, err := pmdictionary.Load()
	if err != nil {
		t.Fatal(err)
	}
	inventory := nodeInventory{nodeID: uuid.New(), typeID: uuid.New(), clusterID: uuid.New()}
	c := config(nil)
	c.Types = inventory
	c.Catalog = &pmdictionary.LiveCatalog{Store: store, Allowlists: inventory, Types: inventory, CollectionInterval: c.CollectionInterval}
	c.Resolver = resolver.TargetResolver{Resolver: &resolver.Resolver{Lister: inventory}}
	h := newRouter(t, c)
	w := call(t, h, "GET", jobs+"?all_fields=true&filter=(eq,preinstalledJob,true)", "", "", 200)
	var result []pm.MeasurementJob
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || len(result) != 1 {
		t.Fatal(w.Body, err)
	}
	j := result[0]
	if !j.PreinstalledJob || j.CollectionInterval != 90 || j.MeasuredResources == nil || len(*j.MeasuredResources) != 1 || j.QualifiedResourceTypes == nil || len(*j.QualifiedResourceTypes) != 1 || (*j.QualifiedResourceTypes)[0] != inventory.typeID {
		t.Fatal(w.Body)
	}
	target := (*j.MeasuredResources)[0]
	if target.ObjectId != inventory.nodeID || target.ObjectTypeId != inventory.typeID || target.ObjectClass != pmdictionary.ClassClusterResource {
		t.Fatal(target)
	}
	path := jobs + "/" + j.PerformanceMeasurementJobId.String()
	w = call(t, h, "GET", path+"?exclude_default=true", "", "", 200)
	var minimal pm.MeasurementJob
	if err := json.Unmarshal(w.Body.Bytes(), &minimal); err != nil || minimal.PerformanceMeasurementJobId != j.PerformanceMeasurementJobId || minimal.MeasuredResources != nil || minimal.MeasurementSelectionCriteria == nil {
		t.Fatal(w.Body, err)
	}
	call(t, h, "DELETE", path, "", "", 403)
}
