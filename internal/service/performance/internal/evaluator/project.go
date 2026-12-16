/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package evaluator

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/resolver"
)

// Record is one O-RAN PerformanceMeasurementRecord. The measured object is
// identified by objectClass + objectId + objectTypeId; the spec's resourceId
// and resourceTypeId are left unset (proposal §5.7).
type Record struct {
	JobID        string
	ObjectClass  string
	ObjectID     string
	ObjectTypeID string
	DefinitionID string
	Timestamp    time.Time
	// SourceSampleTime is when the source last sampled the value, when known.
	SourceSampleTime *time.Time
	Value            float64
	IsSuspect        bool
	Dimensions       map[string]string
}

// Unresolved is a series whose identity matched no inventory object. Per the
// proposal it is dropped and reported, never published with a made-up owner.
type Unresolved struct {
	Identity map[string]string
}

// Project resolves each validated series to its owning object and builds the
// measurement records for mapping m.
func Project(ctx context.Context, r *resolver.Resolver, jobID string, m *pmdictionary.Recipe, series []Series) ([]Record, []Unresolved, error) {
	records := make([]Record, 0, len(series))
	var unresolved []Unresolved
	for _, s := range series {
		obj, ok, err := r.ResolveIdentity(ctx, m.Class, resolveIdentity(s))
		if err != nil {
			return nil, nil, fmt.Errorf("resolve %s %s: %w", m.Class, labelString(s.Identity), err)
		}
		if !ok {
			unresolved = append(unresolved, Unresolved{Identity: s.Identity})
			continue
		}
		records = append(records, Record{
			JobID:            jobID,
			ObjectClass:      obj.ObjectClass,
			ObjectID:         obj.ObjectID,
			ObjectTypeID:     obj.ObjectTypeID,
			DefinitionID:     m.DefinitionID,
			Timestamp:        s.Timestamp,
			SourceSampleTime: s.SourceSampleTime,
			Value:            s.Value,
			IsSuspect:        s.Suspect,
			Dimensions:       s.Dimensions,
		})
	}
	return records, unresolved, nil
}

// resolveIdentity is the identity passed to the resolver: the series identity
// plus its clusterID, when it has one, for a cross-check.
func resolveIdentity(s Series) map[string]string {
	if s.ClusterID == "" {
		return s.Identity
	}
	id := maps.Clone(s.Identity)
	id[ClusterIDLabel] = s.ClusterID
	return id
}
