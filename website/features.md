# Features

## Pools and zones

`spec.ingest` and `spec.search` are pools. Each lists its zones by the exact
`topology.kubernetes.io/zone` value, with `replicas` and `minServing`. The
operator keeps a disruption budget per zone at `minServing` and never removes
a Pod that would leave a zone below it. Ingest Pods roll first, one at a
time; once no writer is draining, the search zones roll side by side, one
Pod in flight per zone.

## Configuration

- `nodeSettings` (instance and pool) and `secretSettings` render into the
  node's `opensearch.yml`. Keys the operator sets itself are refused, as are
  cluster and index keys and unknown `serverless.node.*` keys.
- `clusterSettings` are persisted with `PUT _cluster/settings`. They never
  roll Pods; removing a key resets it.
- `files` mounts Secrets and ConfigMaps under `/etc/oss-files/<name>`.
- Any change to the node's file, image or pinned Secrets makes a new
  revision and replaces Pods: writers one at a time, then each search zone
  side by side with one Pod in flight.

## Node features

| Feature | Spec | Notes |
|---|---|---|
| Security plugin | `security.adminSecretRef` | Immutable Secret with `username`, `password`, `password-hash` (bcrypt) |
| HTTPS, h2c, gRPC, HTTP/3 | `edge` | gRPC uses TLS when `tls` is set; size memory for the edge's buffers |
| Kubernetes membership | `membership: kubernetes` | Needs the node's `kubernetes` feature; Pods roll once after the first boot |
| Native plugins | `plugins`, `pluginPolicy` | Files copied from digest-pinned images; the node checks each library |

## Store

One existing S3-compatible bucket with an immutable credentials Secret. The
node addresses the bucket by path. Deleting an instance never touches the
bucket.
