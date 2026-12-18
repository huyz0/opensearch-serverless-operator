# Kubernetes membership

Nodes find each other through S3 leases by default (`membership: s3-lease`). With `membership: kubernetes`, they also read the EndpointSlices of the instance's headless transport Service, which makes discovery faster. Do not count on it to reduce lease reads: every node keeps running them, the provider adds hints, and the code does not show it cutting them.

```yaml
spec:
  membership: kubernetes
```

## Requirements

- Set it when you create the instance. It cannot change afterwards, because the provider is persisted in the bucket's cluster settings and the operator never takes it back.
- The node image must be built with the node's `kubernetes` Cargo feature. On an image without it, every rolled Pod refuses to boot and the status says why.
- The instance needs an ingest pool.

## What happens

1. The operator creates a ServiceAccount, a Role that may get, list and watch EndpointSlices, and a RoleBinding, before any Pod. Pods mount that account's token.
2. The first Pods boot on `s3-lease`, because the provider is a cluster setting that nothing can write before a node runs.
3. Once an ingest Pod is ready, the operator persists `serverless.membership.provider`, `serverless.membership.kubernetes.service` and `serverless.membership.kubernetes.pod_name_is_node_id` with the instance's other cluster settings, and sets `status.membership: kubernetes`.
4. That is part of the revision, so every Pod rolls once onto the Kubernetes provider. A fleet mixing providers during the roll is safe.

Checked on k3s with RustFS (provisional): the instance rolled once, the nodes logged `seam membership runs kubernetes`, and writes and searches worked.

## Recovery

If Pods were rolled onto an image without the feature, reset the three cluster settings to `null` with a `PUT _cluster/settings` through a node that still runs, then fix the image. A lost `status.membership` (a status rewrite or a restore) rolls the fleet twice: back to the s3-lease revision, then forward again after the repeated PUT.

The operator puts back an edited Role or RoleBinding on its next check, within about 30 s; in between, a node listing EndpointSlices gets 403 and retries.

Back to [Configure an instance](../configure.md).
