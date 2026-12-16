<!--
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
-->

# Performance server PoC

The local CNF-30141 skeleton serves v2.3.0 discovery at
`/O2ims_infrastructurePerformance/api_versions` and
`/O2ims_infrastructurePerformance/v2/api_versions`. The remaining routes
validate incoming requests and return HTTP 501 with a problem document.
The authenticated HTTPS listener uses the same hub credentials, TLS and
middleware as the other O2 services.

## Workstreams

- **A · Persistence and deployment.** `internal/db/repo.Repository` owns jobs,
  collected-measurement history, configuration, subscriptions and the outbox.
  Extend the embedded `000001_baseline` migration. Configuration persistence
  already supports conditional writes. Operator deployment, service account,
  ingress and database provisioning are follow-up work.
- **B · Query path.** `internal/pmdictionary.Catalog` supplies definitions,
  recipes, availability and Tier-0 jobs. `internal/resolver.ScopeResolver`
  expands managed inventory into targets. `internal/thanos.Evaluator` returns
  dimensional samples and coverage per evaluation window.
- **C · API and reporting.** Inject collaborators through
  `api.PerformanceServerConfig`. `internal/reporter.Reporter` owns scheduling
  and per-series watermarks. Both transports implement `reporter.Delivery`.
  In `internal/notifier_provider`, `OutboxDelivery` enqueues webhook reports
  and `StreamProducer` owns sessions. `internal/alarms.AlarmReporter`
  correlates raises and clears by job ID and alarm kind.

## PoC contract decisions

- The performance API owns both dictionary routes. The maintained dictionary
  and mapping drafts live with the proposal. Filter advertised recipes using
  the default and custom allowlists, then verify source bindings in Thanos.
  Exclude the hub as a reporting target. It can collect Ironic data for a
  provisioned physical server.
- The evaluator must verify the source time of each contributing sample.
  For a composite value, `VerifiedSampleTime` returns the oldest contributing
  timestamp within the allowed skew. Missing or unverifiable inputs produce
  unavailable coverage. Report emission time is recorded separately.
- The wire payload carries labels in `extensions.measurementDimensions`.
  Use the recipe's keep-list before constructing a series key. This preserves
  device and mount identities and allows a semantic workload label such as
  `pod` or `job` when the recipe requires it.
- Run a single active reporter. Update its in-memory watermark after successful
  delivery or durable enqueue. Data values stay in Thanos. PostgreSQL stores
  job bookkeeping and reports awaiting webhook delivery.
- NOTIFICATION and STREAM share a report schema. FILE requests receive HTTP
  400. Stream transport, live queries, job alarm calls and reporter scheduling
  are implementation work behind the interfaces.

## Running and regenerating

`performance-server serve` accepts the standard listener, OAuth, TLS and
global cloud ID flags. Set `--thanos-querier-url` or
`PERFORMANCE_THANOS_QUERIER_URL` to select the in-cluster query endpoint.
Set `--collection-interval-floor` or `PERFORMANCE_COLLECTION_INTERVAL_FLOOR`
for the effective ACM interval (default `5m`). Explicit flags take precedence.
The operator does not watch the MultiClusterObservability CRD.

`performance-server migrate` applies the embedded baseline to the
`performance` database as the `performance` user. Set
`ORAN_O2IMS_PERFORMANCE_PASSWORD` in the migration environment.

Run generation from the repository root with the Go version declared in
`go.mod`. Its standard library determines the compressed OpenAPI bytes.

```sh
make mock-gen
PATH="$PWD/bin:$PATH" go generate ./internal/service/performance/...
go test ./internal/service/performance/...
```

Set `PERFORMANCE_TEST_DATABASE_URL` to a disposable PostgreSQL database to
include the up/down migration, version checks and outbox cleanup tests.

The PoC uses the merged proposal, the fork's configuration persistence,
and Brandon Palm's shared client and server startup changes.
[Proposal](../../../docs/proposals/o2-ims-performance/o2ims-performance.md) ·
[Fork PR #1](https://github.com/jmontesi/oran-o2ims/pull/1) ·
[Shared clients](https://github.com/openshift-kni/oran-o2ims/pull/5494) ·
[Shared server](https://github.com/openshift-kni/oran-o2ims/pull/5824)
