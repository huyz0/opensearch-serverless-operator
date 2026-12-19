# Writes, reads and the bucket

This page follows one write and one search through an instance, and lists what the bucket holds. It is the node's behaviour, not the operator's, but you need it to reason about durability, freshness, cost and failures. The node repository's design pages have the full detail: [The write path](https://github.com/huyz0/opensearch-serverless/blob/main/docs/site/design/write-path.md), [The read path](https://github.com/huyz0/opensearch-serverless/blob/main/docs/site/design/read-path.md) and [Growth and failure](https://github.com/huyz0/opensearch-serverless/blob/main/docs/site/design/growth-and-failure.md).

## A write

```mermaid
sequenceDiagram
    participant C as client
    participant I as any node (via the ingest Service)
    participant W as shard's writer (ingest Pod)
    participant S as bucket
    participant R as search Pods
    C->>I: bulk request
    I->>W: forward each item to its shard's writer
    W->>S: one conditional PUT of the node's write log for the window
    S-->>W: created
    W-->>C: acknowledged
    W-)R: push the acknowledged records
    Note over W,S: later, on refresh
    W->>S: upload the new segment as one immutable blob
    W->>S: compare-and-swap the shard's commit register
```

1. The client's request reaches any Pod behind `<name>-ingest`. That node finds each document's shard by hashing its routing value, and each shard's writer by hashing over the live ingest nodes' leases. Every node computes the same answer, so no proxy needs to know who owns what.
2. The writer applies the documents and stages them in its write window. One conditional-create PUT lands the window's records for every shard on that node. The client is answered after that PUT.
3. The writer pushes the acknowledged records to the search Pods subscribed to the shard. They hold them in a small in-memory segment, so the write is searchable before it is published.
4. On refresh (by default within one second, or the index's refresh interval) the writer uploads the shard's new segment as one blob and swaps the shard's commit register to name it. Small segments are merged afterwards.

The writer's log is trimmed only behind a published commit, so at every moment each acknowledged record is in the log, in a published segment, or both.

## A search

1. The client's request reaches any Pod behind `<name>-search`. That node runs the search over each shard of the target indices, on itself or on the shard's readers, and merges the answers.
2. A reader with the shard open answers from its page cache and the pushed records. A reader without it reads the shard's registers from the bucket, then the byte ranges the query needs in one parallel batch, then keeps them in its page cache.
3. The page cache lives on the Pod's `data` volume, sized by `pageCache.size`, and is lost when the Pod goes, unless the pool keeps a disk per slot ([Keep page caches across restarts](../guides/cache-volumes.md)). A replacement Pod otherwise starts cold and warms on its first searches; the node's slow-start ramp holds back how much traffic a new reader takes while it warms.

## What a node failure does

- **A search Pod dies.** Nothing is lost; it held only caches. Searches move to other readers, which may read cold shards from the bucket.
- **An ingest Pod dies.** Its lease stops being renewed. Peers stop sending it work after a refused connection, and a designated peer fences the dead node's write log (so a paused node that wakes up cannot write again) and replays the records no published commit holds. Acknowledged writes are not lost. Writes to its shards fail with 503 or wait until a peer owns them.
- **A writer is paused or partitioned, not dead.** Its next write-log PUT is a conditional create of a slot its successor already created, so the bucket refuses it. Correctness never depends on a lock or on clocks agreeing.

The operator's part in each of these is on [Failure handling](../guides/failures.md).

## What the bucket holds

Everything of an instance is under one prefix in the bucket, `<instance-uid>/` unless `store.s3.prefix` names another: node leases, each node's write log, each shard's commit register and segment blobs, index metadata, persisted cluster settings, and the security plugin's configuration. The operator writes none of it; only the nodes do.

Two consequences:

- By default the prefix is the instance's Kubernetes UID, so an instance deleted and created again starts empty unless it is created with `store.s3.prefix` set to the old prefix. See [Protect the data](../guides/data-safety.md#bring-a-deleted-instance-back).
- The bill is requests. The node is built so that requests grow with nodes and bytes written, never with the number of indices or documents, and an idle index makes none. The node's metrics count every request it makes; see [Monitoring](../guides/monitoring.md).

Back to [Architecture](../architecture.md).
