# Coming from OpenSearch

If you have run OpenSearch, most of what you know about indices, mappings, queries and clients still holds: the node speaks the OpenSearch REST API for the serverless scope, and stock clients connect to it. What changes is everything underneath the API. There is no cluster manager, no shard allocation and no replica copies, and nothing is stored on a Pod's disk that the cluster needs. This page maps the stock concepts onto this system, so the rest of the site reads the way you expect.

## The short version

| In stock OpenSearch | Here |
|---|---|
| Data nodes hold primary and replica shards on local disks | Nodes hold caches only. Every segment, write log, commit and setting lives in one S3-compatible bucket |
| An elected cluster manager publishes cluster state | No manager and no election. Cluster and index metadata are objects in the bucket, changed by conditional writes |
| Shard allocation places primaries and replicas | A shard has one writer, picked by every node from the same hash over the live nodes' leases. Readers are picked the same way. Nothing is moved when a node joins or leaves |
| `number_of_replicas` sets copies for durability and read load | Durability comes from the bucket. `number_of_replicas` above 0 is accepted, ignored and reads back as 0. Read load scales with the search pool |
| Node roles `data`, `ingest`, `cluster_manager` | Pools `ingest` (takes writes and owns shards) and `search` (serves reads, owns nothing). Every node also coordinates any request it receives |
| A lost node triggers replica promotion and recovery copies | A lost node's lease lapses and a peer takes its shards over from the bucket, replaying its write log. No bytes are copied between nodes |
| Snapshots copy segment files to a repository | Snapshots are shallow by default: they record which blobs hold each shard. See [Protect the data](../guides/data-safety.md) |
| Rolling restart: disable allocation, restart, re-enable | The operator drains each Pod before it goes. There is no allocation to disable |
| Settings in `opensearch.yml` and `_cluster/settings` | The same split: node-local values in the file the operator renders, operational knobs as persisted cluster settings. See [Node and cluster settings](../guides/settings.md) |

## A write, from the client's side

A write is acknowledged once its node has written it to the node's **write log** in the bucket: one conditional PUT, shared by every shard the node is writing in that short window. From then on the write survives the loss of the node; a successor replays the log.

A write is **searchable within about a refresh interval**, not at the instant it is acknowledged. The writer pushes acknowledged records straight to the search Pods that serve the shard, which search them from memory before any segment exists. Pass `refresh=true` on a write when the next search must see it, as you would on stock OpenSearch.

Later, on refresh, the writer publishes the shard's new data as one immutable segment blob and moves the shard's commit pointer to it with a compare-and-swap. An index that receives no writes makes no requests to the bucket at all.

[Writes, reads and the bucket](data-path.md) has the whole path with a diagram.

## A search, from the client's side

Any node answers a search. A search Pod that has a shard open serves it from its memory and its page cache. The first search of a shard that no reader has open reads the shard's registers from the bucket, then the parts of the segments the query needs in one parallel batch, so it is slower than the next one. That is the price of an idle index costing nothing.

## Answers that differ from stock

Most differences are named refusals rather than silent changes. The ones you meet first:

- **Wildcard index patterns** on search are refused, because at the design scale a pattern could fan out over millions of indices. Use an alias.
- **`503 unavailable_shards_exception`** on a write means no ingest node was alive to own the shard. Retry.
- **`shard_behind_exception`** on a search sent straight after an index's first write means the shard is still opening. Retry.
- **`_close` and `_open`** are served as index blocks: a closed index answers 403 `cluster_block_exception`, still lists as open, and frees nothing.
- **`profile: true`** returns where the time went across nodes and the bucket, not a per-shard Lucene query tree.

The node repository keeps the full list: [OpenSearch compatibility](https://github.com/huyz0/opensearch-serverless/blob/main/docs/compatibility.md), [Known gaps](https://github.com/huyz0/opensearch-serverless/blob/main/docs/site/known-gaps.md) and [Writes, visibility and durability](https://github.com/huyz0/opensearch-serverless/blob/main/docs/site/concepts.md).

## What Lucene is still doing

Each shard is still a Lucene-format index, written by a Rust port of Lucene: segments, merges and the usual codecs. What changes is where the files live. A segment is uploaded once as an immutable blob and never rewritten, small segments are merged after refresh so a commit lists a bounded number of them, and readers fetch byte ranges of segment files into a page cache instead of opening files on a local disk.

## What the operator adds

The node already handles ownership, takeover, fencing and drains. The operator's job is the Kubernetes side: Pods per pool and zone, the rendered configuration, Services, disruption budgets, rolling a new revision without dropping below a floor, and persisting cluster settings. [Architecture](../architecture.md) describes it, and the [Glossary](../reference/glossary.md) defines the terms used across the site.

Back to [Get started](../get-started.md).
