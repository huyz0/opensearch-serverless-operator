# Protect the data

The bucket is the only durable copy of an instance. Pods, volumes and the operator can all be lost without losing an acknowledged write, but a deleted object in the bucket, a deleted bucket or a lost instance UID cannot be repaired by anything in the cluster. This page lists those risks and what to set up against each.

## The prefix is the key to the data

Every node of an instance stores under one prefix in the bucket: `spec.store.s3.prefix` if set, otherwise the instance's Kubernetes UID and a slash. The operator records it in `status.store.prefix` (`kubectl get oss -o wide` shows it). An instance that is deleted and created again without a prefix gets a new UID and starts empty; the old data stays in the bucket under the old prefix.

### Bring a deleted instance back

1. Find the old prefix: from your records of `status.store.prefix`, or by looking in the bucket for a top-level `<uid>/` holding `cluster/`, `indices/` and `shards/`.
2. Make sure nothing runs on it any more: no instance in any namespace or cluster. In its own namespace the operator holds the new instance back (`PrefixInUse`) while another instance runs on the same bucket and prefix, and while a deleted instance's Pods are still stopping. It cannot see other namespaces or clusters, and two fleets on one prefix would both write the same shards.
3. Create the instance with the same bucket and `store.s3.prefix: <old-uid>/`. Its name can differ. The nodes open the old indices, cluster settings and security configuration, and replay acknowledged writes the old nodes had not published yet, once the old nodes' leases have lapsed (60 s by default).

Checked against the node binary on a local file store (provisional): a node with another cluster name on the same prefix served the old documents and cluster settings, and a write acknowledged by a node killed before it published became searchable on the new one within about half a minute.

`prefix` can be set or removed, but not changed from one value to another in one step. On a running instance, setting it to the prefix already in use pins it in the spec for GitOps; any other value is `InvalidSpec`, and nothing changes until it is removed again.

### Guard against deletion anyway

- **Do not delete an instance you want to keep**, and do not delete its namespace. Owner references make Kubernetes delete everything the instance owns with it, and clients are down until a new instance has adopted the data.
- **Restrict deletes.** Limit `delete` on `opensearchserverlesses` with RBAC, or with a validating admission policy that refuses deletes of instances carrying a label such as `protect: "true"`. GitOps tools that prune should not prune these objects.
- **Write the prefix down.** Keep each instance's `status.store.prefix` next to its bucket, or set `store.s3.prefix` in the spec you keep in Git. A backup of the object itself (for example with Velero) restores it with a new UID, so restore it with `prefix` set.

## Protect the bucket

| Risk | Protection |
|---|---|
| An object deleted or overwritten by mistake, by a script or by a person | Turn on bucket versioning, and a lifecycle rule that expires noncurrent versions after a few days, so storage does not grow without bound |
| A lifecycle rule that expires current objects | Never put an expiry rule on a prefix an instance uses. The node deletes what it no longer needs itself; segments that look old are still live |
| A deleted bucket | Deny `s3:DeleteBucket` in the bucket policy; on AWS, add Object Lock or a replication rule to a second bucket in another account or region |
| A leaked access key | One key per bucket, scoped to that bucket's objects; rotate by creating a new Secret ([Store and credentials](store.md)) |
| Data read at rest | Bucket default encryption; the node sends no encryption headers of its own ([Security model](../learn/security-model.md#data-at-rest)) |

Several instances can share a bucket under their own UID prefixes, but they then share its versioning, its policy and its fate. Use a bucket per environment at least.

## Snapshots

The node serves the snapshot API, with two kinds of repository:

- **The default, shallow snapshot** records which blobs hold each shard and copies none. It is cheap and protects against an index deleted or overwritten through the API: a restore copies the captured blobs into a new index. It does **not** survive the loss of the bucket or of the blobs it names.
- **Export to a stock-format repository** (off by default, `serverless.snapshots.stock.export.enabled` with allow-listed roots) copies each index's files into a layout a stock OpenSearch 3.10 node restores. That is a real second copy, and also a way out of this system.

The node repository's [compatibility notes](https://github.com/huyz0/opensearch-serverless/blob/main/docs/compatibility.md) list what each restores and the settings that turn parts on.

## Recovery point and recovery time

- **A lost Pod, Kubernetes node or zone** loses no acknowledged write (recovery point zero for acknowledged writes): the record is in the bucket before the client hears back. Writes that were sent but not acknowledged may or may not have landed, as with any database; clients retry.
- **Time to serve again** after a lost writer is about the time for peers to notice (a refused connection, or the lease running out, 60 s by default) plus replaying the records the dead node had not published. After a lost reader it is immediate on other readers, with cold-cache latency until they warm.
- **A bucket outage** stops writes and cold reads until the store returns; nodes stay up, answer 503 and recover by themselves ([Failure handling](failures.md)).
- **A lost bucket or prefix** is restored only from your own copy: a replicated bucket or a stock-format export.

Back to [Operations](../operations.md).
