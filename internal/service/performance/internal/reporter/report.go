/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package reporter

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"time"

	"github.com/google/uuid"

	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/thanos"
)

const maxDurationValue = time.Duration(1<<63 - 1)

type evaluationEvent struct {
	at      time.Time
	sample  *thanos.EvaluatedSample
	missing *thanos.Missing
}

type resourceKey struct {
	objectClass  pm.ObjectClass
	objectID     uuid.UUID
	objectTypeID uuid.UUID
}

type sortableValue struct {
	value        pm.MeasurementValue
	definitionID uuid.UUID
	name         string
	collection   time.Time
	dimensions   string
}

type resourceAccumulator struct {
	object pm.MeasuredResource
	values []sortableValue
}

type jobAccumulator struct {
	job       models.MeasurementJob
	resources map[resourceKey]*resourceAccumulator
}

func (e *Engine) buildReport(
	sub models.PerformanceSubscription,
	jobs []models.MeasurementJob,
	entries map[uuid.UUID]pmdictionary.Entry,
	results map[uuid.UUID]thanos.Result,
	state map[SeriesKey]SeriesState,
	now time.Time,
) (pm.PerformanceMeasurementReport, map[SeriesKey]SeriesState, bool, error) {
	next := cloneState(state)
	jobsByID := make(map[uuid.UUID]models.MeasurementJob, len(jobs))
	for _, job := range jobs {
		jobsByID[job.ID] = job
	}
	accumulators := make(map[uuid.UUID]*jobAccumulator)

	for jobID, result := range results {
		job, found := jobsByID[jobID]
		if !found {
			continue
		}
		events := make([]evaluationEvent, 0, len(result.Samples)+len(result.Unavailable))
		for i := range result.Samples {
			sample := &result.Samples[i]
			events = append(events, evaluationEvent{at: sample.EvaluationTime, sample: sample})
		}
		for i := range result.Unavailable {
			missing := &result.Unavailable[i]
			at := now
			if missing.EvaluationTime != nil {
				at = *missing.EvaluationTime
			}
			events = append(events, evaluationEvent{at: at, missing: missing})
		}
		sort.SliceStable(events, func(i, j int) bool {
			if events[i].at.Equal(events[j].at) {
				return events[i].sample != nil && events[j].missing != nil
			}
			return events[i].at.Before(events[j].at)
		})

		for _, event := range events {
			if event.sample != nil {
				sample := *event.sample
				key := NewSeriesKey(sub.ID, jobID, sample)
				candidate, emitted, emit := applySamplePolicy(sub, next[key], sample, now)
				next[key] = candidate
				if !emit {
					continue
				}
				value, err := sampleMeasurementValue(entries[sample.DefinitionID], emitted)
				if err != nil {
					return pm.PerformanceMeasurementReport{}, state, false, err
				}
				addValue(accumulators, job, emitted.Object, value, emitted.DefinitionID,
					entryName(entries[emitted.DefinitionID]), emitted.EvaluationTime, dimensionKey(emitted.Dimensions))
				continue
			}

			missing := *event.missing
			key := seriesKeyForMissing(sub.ID, jobID, missing)
			candidate, emitted, emit := applyMissingPolicy(sub, next[key], missing, now)
			next[key] = candidate
			if !emit {
				continue
			}
			value := missingMeasurementValue(entries, emitted, now)
			definitionID := uuid.Nil
			if emitted.DefinitionID != nil {
				definitionID = *emitted.DefinitionID
			}
			collection := now
			if emitted.EvaluationTime != nil {
				collection = *emitted.EvaluationTime
			}
			addValue(accumulators, job, emitted.Object, value, definitionID,
				entryName(entries[definitionID]), collection, dimensionKey(emitted.Dimensions))
		}
	}

	if len(accumulators) == 0 {
		return pm.PerformanceMeasurementReport{}, next, false, nil
	}

	report := pm.PerformanceMeasurementReport{
		GlobalCloudId:                     e.config.GlobalCloudID,
		NotificationTime:                  now,
		PerformanceSubscriptionId:         sub.ID,
		ConsumerPerformanceSubscriptionId: sub.Definition.ConsumerPerformanceSubscriptionId,
	}
	for _, jobID := range sortedJobIDs(accumulators) {
		accumulator := accumulators[jobID]
		jobReport := pm.JobReport{
			PerformanceJobId: accumulator.job.ID,
			ConsumerJobId:    accumulator.job.Definition.ConsumerPerformanceJobId,
		}
		for _, key := range sortedResourceKeys(accumulator.resources) {
			resource := accumulator.resources[key]
			resourceReport := pm.ResourceReport{
				ObjectClass:  resource.object.ObjectClass,
				ObjectId:     resource.object.ObjectId,
				ObjectTypeId: resource.object.ObjectTypeId,
			}
			sort.Slice(resource.values, func(i, j int) bool {
				return lessValue(resource.values[i], resource.values[j])
			})
			for _, value := range resource.values {
				resourceReport.MeasurementValues = append(resourceReport.MeasurementValues, value.value)
			}
			jobReport.MeasuredResources = append(jobReport.MeasuredResources, resourceReport)
		}
		report.JobReports = append(report.JobReports, jobReport)
	}
	return report, next, true, nil
}

func applySamplePolicy(
	sub models.PerformanceSubscription,
	previous SeriesState,
	sample thanos.EvaluatedSample,
	now time.Time,
) (SeriesState, thanos.EvaluatedSample, bool) {
	candidate := previous
	candidate.LastEvaluationTime = sample.EvaluationTime
	candidate.LastValue = sample.Value
	candidate.LastSample = sample
	candidate.LastUnavailableStatus = ""
	candidate.LastUnavailableReason = ""

	frequency := sub.Definition.MeasurementReportingFrequency
	suppress := frequency.SuppressRedundant != nil && *frequency.SuppressRedundant
	heartbeat := secondsDuration(0)
	if frequency.HeartbeatInterval != nil {
		heartbeat = secondsDuration(*frequency.HeartbeatInterval)
	}
	mode := frequency.SubscriptionMode
	if mode == pm.TARGETDEFINED {
		if suppress {
			mode = pm.ONCHANGE
		} else {
			mode = pm.SAMPLE
		}
	}

	if previous.LastEvaluationTime.IsZero() {
		candidate.LastReportedAt = now
		candidate.LastReportedSample = sample
		return candidate, sample, true
	}
	if !sample.EvaluationTime.After(previous.LastEvaluationTime) {
		return previous, thanos.EvaluatedSample{}, false
	}

	unchanged := previous.LastUnavailableStatus == "" &&
		sample.Value == previous.LastValue && sample.IsSuspect == previous.LastSample.IsSuspect
	emit := false
	switch mode {
	case pm.SAMPLE:
		emit = !suppress || !unchanged
	case pm.ONCHANGE:
		emit = !unchanged
	}
	if emit {
		candidate.LastReportedAt = now
		candidate.LastReportedSample = sample
		return candidate, sample, true
	}
	if suppress && heartbeat > 0 && !previous.LastReportedAt.IsZero() &&
		now.Sub(previous.LastReportedAt) >= heartbeat {
		candidate.LastReportedAt = now
		if previous.LastReportedSample.EvaluationTime.IsZero() &&
			previous.LastReportedSample.Object.ObjectId == uuid.Nil {
			candidate.LastReportedSample = sample
			return candidate, sample, true
		}
		return candidate, previous.LastReportedSample, true
	}
	return candidate, thanos.EvaluatedSample{}, false
}

func applyMissingPolicy(
	sub models.PerformanceSubscription,
	previous SeriesState,
	missing thanos.Missing,
	now time.Time,
) (SeriesState, thanos.Missing, bool) {
	status := string(pm.DATAUNAVAILABLE)
	candidate := previous
	changed := previous.LastUnavailableStatus != status || previous.LastUnavailableReason != missing.Reason
	evaluationTime := now
	if missing.EvaluationTime != nil {
		evaluationTime = *missing.EvaluationTime
	}

	if missing.EvaluationTime != nil && !previous.LastEvaluationTime.IsZero() {
		if evaluationTime.Before(previous.LastEvaluationTime) {
			return previous, thanos.Missing{}, false
		}
		if evaluationTime.Equal(previous.LastEvaluationTime) && !changed {
			return previous, thanos.Missing{}, false
		}
	}

	candidate.LastEvaluationTime = evaluationTime
	if candidate.LastEvaluationTime.Before(previous.LastEvaluationTime) {
		candidate.LastEvaluationTime = previous.LastEvaluationTime
	}
	candidate.LastUnavailableStatus = status
	candidate.LastUnavailableReason = missing.Reason
	candidate.LastValue = 0
	candidate.LastSample = thanos.EvaluatedSample{}

	frequency := sub.Definition.MeasurementReportingFrequency
	suppress := frequency.SuppressRedundant != nil && *frequency.SuppressRedundant
	heartbeat := secondsDuration(0)
	if frequency.HeartbeatInterval != nil {
		heartbeat = secondsDuration(*frequency.HeartbeatInterval)
	}

	if previous.LastUnavailableStatus == "" || changed {
		candidate.LastReportedAt = now
		return candidate, missing, true
	}
	if !suppress {
		candidate.LastReportedAt = now
		return candidate, missing, true
	}
	if heartbeat > 0 && !previous.LastReportedAt.IsZero() && now.Sub(previous.LastReportedAt) >= heartbeat {
		candidate.LastReportedAt = now
		return candidate, missing, true
	}
	return candidate, thanos.Missing{}, false
}

func seriesKeyForMissing(subscriptionID, jobID uuid.UUID, missing thanos.Missing) SeriesKey {
	definitionID := uuid.Nil
	if missing.DefinitionID != nil {
		definitionID = *missing.DefinitionID
	}
	return SeriesKey{
		SubscriptionID: subscriptionID,
		JobID:          jobID,
		ObjectID:       missing.Object.ObjectId,
		ObjectClass:    missing.Object.ObjectClass,
		DefinitionID:   definitionID,
		Dimensions:     dimensionKey(missing.Dimensions),
	}
}

func sampleMeasurementValue(
	entry pmdictionary.Entry, sample thanos.EvaluatedSample,
) (pm.MeasurementValue, error) {
	raw, err := json.Marshal(sample.Value)
	if err != nil {
		return pm.MeasurementValue{}, fmt.Errorf("marshal measurement value: %w", err)
	}
	value := json.RawMessage(raw)
	name := entry.Definition.MeasurementName
	measurementID := entry.Definition.PerformanceMeasureId
	result := pm.MeasurementValue{
		PerformanceMeasureName:    &name,
		PerformanceMeasurementId:  &measurementID,
		MeasurementCollectionTime: &sample.EvaluationTime,
		IsSuspect:                 sample.IsSuspect,
		Value:                     &value,
	}
	if len(sample.Dimensions) > 0 {
		dimensions := sample.Dimensions
		result.Extensions = &pm.MeasurementValueExtensions{MeasurementDimensions: &dimensions}
	}
	return result, nil
}

func missingMeasurementValue(
	entries map[uuid.UUID]pmdictionary.Entry, missing thanos.Missing, now time.Time,
) pm.MeasurementValue {
	collection := now
	if missing.EvaluationTime != nil {
		collection = *missing.EvaluationTime
	}
	result := pm.MeasurementValue{
		MeasurementCollectionTime: &collection,
		IsSuspect:                 true,
	}
	extensions := pm.MeasurementValueExtensions{
		DataStatus: dataStatusPtr(pm.DATAUNAVAILABLE),
	}
	if missing.DefinitionID != nil {
		scope := pm.MeasurementValueExtensionsUnavailableScopeMEASURE
		extensions.UnavailableScope = &scope
		extensions.MeasurementTypeId = missing.DefinitionID
		if entry, found := entries[*missing.DefinitionID]; found {
			name := entry.Definition.MeasurementName
			measurementID := entry.Definition.PerformanceMeasureId
			result.PerformanceMeasureName = &name
			result.PerformanceMeasurementId = &measurementID
		}
	} else {
		scope := pm.MeasurementValueExtensionsUnavailableScopeRESOURCE
		extensions.UnavailableScope = &scope
	}
	if len(missing.Dimensions) > 0 {
		dimensions := missing.Dimensions
		extensions.MeasurementDimensions = &dimensions
	}
	result.Extensions = &extensions
	return result
}

func addValue(
	accumulators map[uuid.UUID]*jobAccumulator,
	job models.MeasurementJob,
	object pm.MeasuredResource,
	value pm.MeasurementValue,
	definitionID uuid.UUID,
	name string,
	collection time.Time,
	dimensions string,
) {
	jobBucket, found := accumulators[job.ID]
	if !found {
		jobBucket = &jobAccumulator{job: job, resources: make(map[resourceKey]*resourceAccumulator)}
		accumulators[job.ID] = jobBucket
	}
	key := resourceKey{objectClass: object.ObjectClass, objectID: object.ObjectId, objectTypeID: object.ObjectTypeId}
	resource, found := jobBucket.resources[key]
	if !found {
		resource = &resourceAccumulator{object: object}
		jobBucket.resources[key] = resource
	}
	resource.values = append(resource.values, sortableValue{
		value:        value,
		definitionID: definitionID,
		name:         name,
		collection:   collection,
		dimensions:   dimensions,
	})
}

func sortedJobIDs(accumulators map[uuid.UUID]*jobAccumulator) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(accumulators))
	for id := range accumulators {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i].String() < ids[j].String() })
	return ids
}

func sortedResourceKeys(resources map[resourceKey]*resourceAccumulator) []resourceKey {
	keys := make([]resourceKey, 0, len(resources))
	for key := range resources {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].objectClass != keys[j].objectClass {
			return keys[i].objectClass < keys[j].objectClass
		}
		if keys[i].objectID != keys[j].objectID {
			return keys[i].objectID.String() < keys[j].objectID.String()
		}
		return keys[i].objectTypeID.String() < keys[j].objectTypeID.String()
	})
	return keys
}

func lessValue(a, b sortableValue) bool {
	if a.definitionID != b.definitionID {
		return a.definitionID.String() < b.definitionID.String()
	}
	if a.name != b.name {
		return a.name < b.name
	}
	if !a.collection.Equal(b.collection) {
		return a.collection.Before(b.collection)
	}
	return a.dimensions < b.dimensions
}

func cloneState(state map[SeriesKey]SeriesState) map[SeriesKey]SeriesState {
	cloned := make(map[SeriesKey]SeriesState, len(state))
	for key, value := range state {
		cloned[key] = value
	}
	return cloned
}

func entryName(entry pmdictionary.Entry) string {
	return entry.Definition.MeasurementName
}

func dimensionKey(dimensions map[string]string) string {
	values := url.Values{}
	for key, value := range dimensions {
		values.Set(key, value)
	}
	return values.Encode()
}

func dataStatusPtr(value pm.MeasurementValueExtensionsDataStatus) *pm.MeasurementValueExtensionsDataStatus {
	return &value
}

func secondsDuration(seconds int) time.Duration {
	if seconds <= 0 {
		return 0
	}
	maxSeconds := int64(maxDurationValue) / int64(time.Second)
	if int64(seconds) > maxSeconds {
		return maxDurationValue
	}
	return time.Duration(seconds) * time.Second
}
