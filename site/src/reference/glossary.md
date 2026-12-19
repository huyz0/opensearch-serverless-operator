# Glossary

The terms this site and the node's logs use, in alphabetical order. Where a term has a stock OpenSearch near-equivalent, the entry says how it differs.

| Term | Meaning |
|---|---|
| **Bucket** | The S3-compatible bucket that holds everything durable of an instance, under `<instance-uid>/`. The only durable tier |
| **Cluster setting** | A setting persisted in the bucket through `PUT _cluster/settings` and read by running nodes without a restart. Set with `clusterSettings` |
| **Commit register** | A small object per shard naming its published segments, changed only by compare-and-swap. Publishing a segment means swapping it |
| **Drain** | `POST /_serverless/drain`: the node marks itself not ready and waits so clients stop being routed to it. The preStop hook runs it; the shutdown that follows (`SIGTERM`) publishes and hands back the node's shards |
| **Fencing** | How a paused or partitioned writer is kept from writing: its next write-log slot is a conditional create that the bucket refuses once a successor has taken the slot. No lock or leader is involved |
| **Floor** | A zone's `minServing`: the operator never removes a Pod if fewer than this many others would stay Ready, and the zone's disruption budget uses it as `minAvailable` |
| **Hand-back** | On shutdown after a drain, a writer publishes and gives up each shard it holds so a peer takes it at once, rather than after its lease lapses |
| **Ingest pool** | The Pods that take writes and own shards, each shard by exactly one writer. Like stock data nodes holding primaries, except they hold no durable data |
| **Instance** | One `OpenSearchServerless` object: a whole cluster in stock terms |
| **Lease** | A small object each node renews in the bucket, naming its address and roles. The set of live leases is the membership; a lapsed lease means a dead node |
| **Node setting** | A setting read from the node's `opensearch.yml` at start. Set with `nodeSettings`; a change rolls the Pods |
| **Page cache** | A per-Pod disk cache of segment bytes read from the bucket, sized by `pageCache.size`; lost with the Pod unless `pageCache.volume` is `Persistent` |
| **Slot** | With a `Persistent` page cache, a numbered place in a pool's zone whose Pod name, node id and claim stay the same across Pods |
| **Pool** | The `ingest` or the `search` group of Pods, each with its own zones, resources and revision |
| **Revision** | A hash of everything a pool's nodes read at start. When it changes, the pool's Pods are replaced one by one |
| **Search pool** | The Pods that serve searches. They own nothing and receive the writers' pushes of recent writes. Unlike stock replicas they hold no copy of the data, only caches |
| **Segment** | An immutable Lucene segment, uploaded once as one blob and never rewritten |
| **Settle** | A new Pod is settled once it has been Ready for `minReadySeconds`; only settled Pods count toward the floor |
| **Slow-start ramp** | A new search node takes a growing share of traffic over its first 30 s or more, so its cold cache does not cause a burst of slow searches |
| **Surge Pod** | A Pod at the new revision created before an old one is removed during a rollout |
| **Takeover** | A live writer taking a dead writer's shard: it fences the dead node's log and replays the records no published commit holds |
| **Write log** | One per ingest node, in the bucket. A write is acknowledged after its record is in the log; every shard on the node shares it |
| **Write window** | The short period in which a writer collects records from all its shards before one PUT of its write log |
| **Zone** | An availability zone: a pool's Pods in one `topology.kubernetes.io/zone`, with its own replica count, floor and disruption budget |

Back to the [Reference](../reference.md).
