# Catalog provenance

The catalog JSON files listed below are the performance measure catalog from
[openshift-kni/oran-o2ims#5313](https://github.com/openshift-kni/oran-o2ims/pull/5313),
copied verbatim from that pull request's head commit
`b6b8da91f050624b3f7683501a09f6f934d5649f`, directory
`docs/proposals/o2-ims-performance/performance-dictionaries/`:

- `prometheus-mappings.json`
- `cluster-resource.json`
- `node-cluster.json`
- `physical-server.json`

When #5313 merges or the catalog changes, refresh these four files together
and update the commit above. The loader rejects a mapping whose definition is
missing, so the files must stay in sync. Measure object classes in this
catalog are fully qualified names (`oran.o2ims.cluster.NodeCluster`,
`oran.o2ims.cluster.ClusterResource`, `oran.o2ims.resource.Resource`).

Two files are maintained here rather than copied from #5313:

- `overrides.json`: reviewed corrections to recipes (a `sumBy` aggregation, a
  `disable` reason, omitted identity or dimension labels, or a missing source
  scope requirement), each with the evidence that justified it.
- `tier0.json`: the measures of the preinstalled Tier-0 jobs, per measure
  object class (proposal §9.6). Physical-server measures use the catalog's
  names, which differ from the proposal's table; the loader rejects a name the
  catalog does not have.

After any change to these files, regenerate the resolver's golden file with
`go test ./internal/service/performance/internal/resolver/ -update` and review
the diff of `resolver/testdata/catalog.golden.json`.
