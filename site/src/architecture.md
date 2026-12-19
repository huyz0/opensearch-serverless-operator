# Architecture

The operator is one controller in one Deployment. It watches `OpenSearchServerless` objects in its namespace and renders everything else from them: a ConfigMap per pool and revision, the node Pods, two client Services and a headless transport Service, and a disruption budget per pool and zone. It writes nothing to the bucket itself; only the nodes do.

```mermaid
flowchart LR
    Op[oss-operator] -->|Pods, Services, PDBs, ConfigMaps| K8s[Kubernetes API]
    Op -->|PUT _cluster/settings| Ingest
    Clients --> IngestSvc[ingest Service] --> Ingest[ingest Pods]
    Clients --> SearchSvc[search Service] --> Search[search Pods]
    Ingest --> S3[(S3-compatible bucket)]
    Search --> S3
    Ingest <-->|transport| Search
```

## One change per pass

Each reconcile pass makes at most one Pod change and then returns. The planner picks the first of these that applies:

1. Remove a Pod that finished or failed.
2. Create a Pod in a zone below its `replicas`.
3. Roll: create a surge Pod at the new revision, or retire an old one once the zone's floor allows it.
4. Scale down: remove the newest surplus Pod while the zone stays at or above `minServing`.

Cluster settings are sent only on a pass that creates or deletes no Pod. Because each pass recomputes the plan from the Pods and the revision, an operator restarted mid-rollout simply carries on. [Revisions and rollouts](learn/rollouts.md) has the order in detail.

## Planning from the cache

Passes plan from the informer cache, which holds only objects carrying the instance's UID label. A pass whose plan creates or deletes a Pod plans again from a direct read and makes only the change that read calls for, so a stale cache (a broken watch, an API server restart) never creates or deletes a Pod by itself. The cost is one LIST per Pod change. In the envtest cost test, 90 Pod status updates across ten instances made no Pod LISTs and no Secret GETs, against 100 of each before. `--workers` (default 4) reconciles instances in parallel.

## What the node does itself

The node does most of the work a Java operator would have to orchestrate:

| Need | Node |
|---|---|
| Readiness and graceful stop | `GET /_serverless/ready`, `POST /_serverless/drain` |
| Shard ownership, takeover, fencing | S3 leases and conditional writes |
| Joining without a cold-cache spike | slow-start ramp and hand-back |
| Operational settings | persisted cluster settings |
| Metrics | `GET /_prometheus/metrics` |

So the operator only places Pods, renders their file, and decides when a Pod may go.

## Read next

- [Writes, reads and the bucket](learn/data-path.md): what the nodes do with a write and a search
- [Pools, zones and floors](learn/pools-and-zones.md)
- [Revisions and rollouts](learn/rollouts.md)
- [Probes, drain and Pod shape](learn/node-pods.md)
- [Security model](learn/security-model.md)
- The full design with its decisions and reviews: [Design: the Rust-only operator](reference/design.md)
- Back to the [overview](introduction.md)
