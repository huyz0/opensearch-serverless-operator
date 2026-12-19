# Capacity, limits and scaling

Sizing an instance means choosing how many Pods each pool runs in each zone, how much memory and page cache each Pod gets, and how much bucket traffic that will cost. No data has to move when you change any of these, so start small, measure, and adjust. This page gives the shape of each decision and the hard limits; there are no production-measured sizing tables yet.

## Pick a topology

- **Two pools.** Run both `ingest` and `search`. A pool alone is accepted for tests, but then the same Pods take writes and searches and you cannot scale them apart.
- **Two or more zones per pool.** A pool in one zone loses all its Pods with that zone. With two zones, the [failure tests](failures.md) show the other zone carrying on.
- **At least two ingest Pods.** With one, writes fail with 503 for as long as it restarts or rolls. With two or more, a peer takes over a lost writer's shards.
- **`minServing` below `replicas`.** The floor is also each zone's disruption budget (`minAvailable: minServing`). With `minServing` equal to `replicas`, rollouts still work (they surge first), but `kubectl drain` and the cluster autoscaler can never evict a Pod of that zone, and node maintenance blocks. `replicas - 1` is a good default for a zone of two or more.

A starting point for a small production instance: ingest 2 zones x 2 replicas, search 2 zones x 2 replicas, each `minServing: 1`.

## Size a Pod

| Knob | What it decides | Guidance |
|---|---|---|
| `resources.requests.memory` | The node's whole memory budget: `serverless.node.memory_bytes` is 75% of it, split into pools for request bodies, queries, write buffers, open indices and transport. The rest is headroom for the process | Set the limit equal to the request. At least 768Mi; about 2Gi with gRPC and HTTP/3 on default limits ([Listeners](edge.md#memory)). Overload shows as 429 answers, not crashes |
| `resources.requests.cpu` | Parsing, analysis, scoring, merges | Required; a pool without a CPU request is refused. Measure under your own load |
| `pageCache.size` | The disk tier for segment bytes read from the bucket | Size it to the hot part of the data a search Pod serves; misses become bucket GETs and latency. The `data` volume's limit is this plus 1Gi (plus 640Mi per plugin), so the Kubernetes node needs that much ephemeral storage |

## Scale

Change a zone's `replicas`. New Pods are created one per reconcile pass and take traffic after the node's slow-start ramp. Removed Pods are drained one at a time and never below the floor. Nothing is copied: a new writer takes shards over from the bucket, a new reader warms its cache on its first searches.

The `OpenSearchServerless` resource has no `scale` subresource, so a HorizontalPodAutoscaler cannot drive it. Autoscale by patching `replicas` from your own controller or pipeline, for example on the search Pods' CPU or search latency ([Monitoring](monitoring.md)).

How long changes take: a rollout of a zone takes roughly replicas x (boot + `minReadySeconds` + drain), with ingest zones one after another and search zones side by side. See [Revisions and rollouts](../learn/rollouts.md#how-long-it-takes).

## Cost

The bucket bill is requests plus storage. The node is built so that requests grow with the number of nodes and the bytes written, not with documents or indices, and an idle index makes no requests. Writes cost about one PUT per write window per ingest node, plus a blob and a register swap per published refresh. Searches cost GETs only on cache misses. Every node counts its own requests in `oss_s3_requests_total` and `oss_s3_cost_units_total`; watch those before and after a change. The node repository records the request count of each path in [Request budgets](https://github.com/huyz0/opensearch-serverless/blob/main/docs/request-budgets.md) (measured against an emulator, provisional).

## Hard limits

| Limit | Value | Set by |
|---|---|---|
| Instance name | a DNS label of at most 42 characters, starting with a letter | the operator (`InvalidSpec`) |
| Zones per pool | 1 to 16 | the API |
| Pods per zone | 0 to 1,000 | the API |
| Pod memory request | at least 768Mi | the API |
| `minReadySeconds` | 0 to 3,600 | the API |
| Tolerations per pool | 32 | the API |
| `files` | 16 | the API |
| Plugin images | 32; a policy of at most 64 entries and 256 KiB | the API and the operator |
| `clusterSettings`, `nodeSettings`, `secretSettings` | 256, 256 and 64 keys | the API |
| Nodes per instance | the node is designed for hundreds of nodes per instance, then another instance | the node |
| Instances per operator | no fixed limit; `--workers` (default 4) instances are reconciled at once | the operator |

Back to [Configure an instance](../configure.md).
