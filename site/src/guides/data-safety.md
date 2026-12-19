# Protect the data

The bucket is the only durable copy of an instance. Pods, volumes and the operator can all be lost without losing an acknowledged write, but a deleted object in the bucket, a deleted bucket or a lost instance UID cannot be repaired by anything in the cluster. This page lists those risks and what to set up against each.

## The instance UID is the key to the data

Every node of an instance stores under `<instance-uid>/` in the bucket, where the UID is the `OpenSearchServerless` object's Kubernetes UID. An instance that is deleted and created again, even with the same name, spec and bucket, gets a new UID and starts empty. The old prefix stays in the bucket, but no field of the spec can point a new instance at it.

So, until the API can adopt an existing prefix:

- **Do not delete an instance you want to keep**, and do not delete its namespace. Owner references make Kubernetes delete everything the instance owns with it.
- **Guard against it.** Restrict `delete` on `opensearchserverlesses` with RBAC, or with a validating admission policy that refuses deletes of instances carrying a label such as `protect: "true"`. GitOps tools that prune should not prune these objects.
- **Back up the object.** A backup of the namespace's objects (for example with Velero) does not help: a restored object gets a new UID. Record each instance's UID (`kubectl get oss <name> -o jsonpath='{.metadata.uid}'`) next to its bucket, so a person can at least find the data.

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
