<!--
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
-->

# Performance server PoC

The Inventory controller runs `performance-server migrate` in the init container
and `performance-server serve` in the application container. The HTTPS listener
serves `/healthz` and O2 version discovery at
`/O2ims_infrastructurePerformance/api_versions` and
`/O2ims_infrastructurePerformance/v2/api_versions`. GET, PUT and PATCH on
`/O2ims_infrastructurePerformance/v2/performanceServiceConfiguration` read
and update the singleton PostgreSQL configuration. Each returns an ETag.
Send it in `If-Match` to make a write conditional. Use `If-None-Match`
to allow a write only when none of its tags match. A failed precondition
returns 412. PATCH returns the resulting values of changed attributes
and preserves the ETag for a no-op.

The management API resolves preinstalled jobs per inventory type. Job reads
return metadata and measurement membership history. Sample values belong to
subscription reports. Both lists filter before paging and field selection.
Follow the returned Link to continue the same query.

Consumer job lifecycle and subscription CRUD use the injected `repo.Repository`.
Until the PostgreSQL implementation provides that interface, the deployed
service exposes catalog jobs and configuration. Operations requiring the
missing store return 503. The API persists suspension windows through the
repository. The reporter applies scheduled changes and handles delivery.

## Workstreams

- **Persistence and deployment.** The operator provisions the service,
  credentials, PostgreSQL database and migration, ingress, monitoring and
  service account. Configuration persistence supports conditional writes.
  Implement job, collected-measurement, subscription and notification-outbox
  operations against the shared repository interface. Keep each definition's
  add/remove history until its job is purged. A deprecated job is eligible for
  purge once its last associated measurement has expired.
- **Catalog, scope and queries.** Start P2a with one KubernetesNode CPU measure,
  resolve it through the shared cluster and inventory clients, and verify its
  value and attribution. P2b adds the versioned catalog, filtered at startup
  and on changes to the two ACM allowlist ConfigMaps. Keep definitions needing
  the deferred raw-read path out of the advertised catalog. The resource API
  serves dictionaries for physical resource types. The cluster API serves
  them for node cluster and cluster resource types. Each also exposes a
  by-ID read for dictionaries in its own layer. The discovery routes currently
  return 501. The draft dictionaries shipped with the proposal need validation.
  The performance service constructs the live catalog and inventory clients:
  `pmdictionary.Store` loads the embedded catalog and reviewed overrides,
  `resolver.Resolver` bounds queries to a scope and attributes returned series
  to inventory objects, `thanos.Client` and `thanosmock` run PromQL over HTTP,
  and `evaluator.RangeEvaluator` evaluates time ranges.
- **Job lifecycle and reporting.** The API checks the MCO interval at admission.
  Read it again on evaluation ticks
  using the injected `PerformanceServerConfig.CollectionInterval` function.
  Reject sub-floor requests and clamp existing jobs if the floor rises.
  For each recipe, group expected targets by collecting cluster, verified source
  binding and covered window. Issue one PromQL range query per group. Attribute
  each series to its inventory target and report missing evaluation steps for
  expected targets. Use the evaluation instant for `measurementCollectionTime`.
  P4 adds single-active reporting, in-memory per-series change and heartbeat
  state, callback validation and NOTIFICATION delivery through the outbox.
  Report missing coverage using job status and DATA_UNAVAILABLE. FILE and
  STREAM are P5 features. The MVP rejects both with HTTP 400.
  P4 adds the subscription adapter in `internal/notifier_provider/subscription.go`
  and the PostgreSQL outbox listener in `internal/listener/pg_listener.go`.

## Running and regenerating

Use `--thanos-querier-url` or `PERFORMANCE_THANOS_QUERIER_URL` to select the
query endpoint. Use `--mco-name` if the hub uses a name other than
`observability`. ACM sets the collection floor via
`MultiClusterObservability.spec.observabilityAddonSpec.interval` in seconds.
An omitted interval defaults to 300 seconds. The service can start without the
MCO CRD. Migrations use `ORAN_O2IMS_PERFORMANCE_PASSWORD`.

Use the Go version in `go.mod` for reproducible embedded OpenAPI documents.

```sh
make go-generate generate manifests bundle
go test ./internal/service/performance/...
```

Set `PERFORMANCE_TEST_DATABASE_URL` to a disposable database to exercise the
PostgreSQL migration and constraints.

[Design and phasing](../../../docs/proposals/o2-ims-performance/o2ims-performance.md) ·
[Configuration persistence](https://github.com/jmontesi/oran-o2ims/pull/1) ·
[Shared clients](https://github.com/openshift-kni/oran-o2ims/pull/5494) ·
[Shared server runtime](https://github.com/openshift-kni/oran-o2ims/pull/5824)
