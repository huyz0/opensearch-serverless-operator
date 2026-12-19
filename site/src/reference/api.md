# API: OpenSearchServerless

`OpenSearchServerless` (short name `oss`) is a namespaced resource in `serverless.opensearch.org/v1alpha2`. One object runs one instance of the Rust `oss-node`. The CRD is generated from [`api/v1alpha2/types.go`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/api/v1alpha2/types.go) by controller-gen, and its CEL rules refuse most invalid specs at admission.

## spec

At least one of `ingest` and `search` is required; a working instance needs both. The instance name must be a DNS label of at most 42 characters starting with a letter, since Service, ConfigMap and label names are built from it.

| Field | Type | Notes |
|---|---|---|
| `image` | string, required | The `oss-node` image pinned by digest: `repo@sha256:<64 hex>`. |
| `store.s3` | [S3Store](#s3store), required | The bucket and credentials. |
| `membership` | `s3-lease` (default) or `kubernetes` | Cannot change. See [Kubernetes membership](../guides/membership.md). |
| `nodeSettings` | map of string to string, up to 256 | `opensearch.yml` keys for every node. Owned keys, `path.*`, `force.*`, `index.*` and `serverless.*` keys outside `serverless.node.` are refused. |
| `secretSettings` | map of string to [SecretKeyReference](#secretkeyreference), up to 64 | Node settings whose values come from Secrets. Same key rules; a key cannot be in both maps. |
| `clusterSettings` | map of string to JSON, up to 256 | Persisted with `PUT _cluster/settings`. Strings, numbers, booleans and lists; no objects and no `serverless.membership.*`. Never rolls Pods. |
| `edge` | [Edge](#edge) | Listeners beyond HTTP on 9200. |
| `files` | list of [FileMount](#filemount), up to 16 | Secrets and ConfigMaps mounted at `/etc/oss-files/<name>`. |
| `security` | `{adminSecretRef: {name}}` | Turns on the security plugin. The Secret holds `username`, `password` and `password-hash` (bcrypt). |
| `plugins` | list of [Plugin](#plugin), up to 32 | Images that carry native plugin libraries. |
| `pluginPolicy` | object | The node's `{"plugins": [...]}` policy. Changing it rolls Pods. |
| `networkPolicy` | [NetworkPolicy](#networkpolicy) | When set, the operator keeps a NetworkPolicy over the instance's Pods. Absent, none. Never rolls Pods. |
| `storage` | [Storage](#storage) | `mode: S3` (default) or `EBS`, a disk per node kept across restarts. See [Storage mode EBS](../guides/ebs-mode.md). |
| `ingest` | [Pool](#pool) | The ingest nodes, which own the write logs. |
| `search` | [Pool](#pool) | The search nodes. |

### S3Store

| Field | Type | Notes |
|---|---|---|
| `bucket` | string, required | An existing bucket, `^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`. Cannot change. |
| `region` | string, required | Signs requests, `^[a-z0-9][a-z0-9-]{0,30}[a-z0-9]$`. Cannot change. |
| `endpoint` | string, required | `http(s)://host[:port]` with no path. |
| `credentialsSecretRef` | `{name}`, required | Immutable Secret with `access-key-id` and `secret-access-key`. Its UID is pinned. |
| `prefix` | string, up to 256 | The key prefix of the instance's data, ending in `/`, segments of letters, digits, `.`, `_` and `-` starting with a letter or digit. Unset: the instance's UID and `/`. Can be set or removed, but not changed from one value to another; on a running instance any value but `status.store.prefix` is `InvalidSpec` until removed. See [Protect the data](../guides/data-safety.md#bring-a-deleted-instance-back). |

### SecretKeyReference

| Field | Type | Notes |
|---|---|---|
| `secretRef` | `{name}`, required | A Secret in the instance's namespace. |
| `key` | string, required | The key in that Secret. |

### Edge

| Field | Type | Notes |
|---|---|---|
| `tls` | `{port, secretRef, clientCASecretRef, plainHTTP}` | HTTPS (HTTP/1.1 and HTTP/2) from a `kubernetes.io/tls` Secret; `clientCASecretRef` (a Secret with `ca.crt`) requires client certificates. `plainHTTP`: `Exposed` (unset) keeps 9200 on the role Services; `PodOnly` takes it off them, without rolling Pods, and cannot be set with `h2c`. |
| `h2c` | `{port}` | Clear-text HTTP/2. |
| `grpc` | `{port}` | The gRPC API; TLS when `tls` is set. |
| `h3` | `{port}` | HTTP/3 over UDP; needs `tls`. |

Ports are 1024 to 65535; TCP ports must differ from each other and from 9200 and 9300.

### NetworkPolicy

| Field | Type | Notes |
|---|---|---|
| `clients` | list of NetworkPolicyPeer, up to 32 | May reach the client ports: 9200 unless `plainHTTP` is `PodOnly`, and the edge ports. Empty: any source. |
| `metrics` | list of NetworkPolicyPeer, up to 32 | May reach 9200, for `/_prometheus/metrics`. |

The instance's own Pods always reach every port of each other, and the operator's Pods (`--operator-pod-labels`) reach 9200. `networkPolicy: {}` therefore only locks transport on 9300 to the instance. See [Security model](../learn/security-model.md#recommended-networkpolicy).

### Storage

| Field | Type | Notes |
|---|---|---|
| `mode` | `S3` (default) or `EBS` | Can change from S3 to EBS, not back. EBS needs nodes in at least 3 zones and refuses `pageCache`. |
| `localCopies.storageClassName` | string | The disks' class, which must bind `WaitForFirstConsumer`. Unset, the cluster's default. Cannot change. |
| `localCopies.size` | quantity, required in EBS | Each node's disk, at least 10Gi. Can grow, not shrink. |
| `localCopies.quorumLogSize` | quantity | The quorum log replica's share. Default a quarter of the smallest disk, at most 64Gi, fixed when the mode is first persisted (`status.storage.quorumLogBytes`). Cannot change. |
| `localCopies.replaceLost` | boolean, default true | Start a slot on a new disk once its claim is `Lost` or its PersistentVolume is gone. |

### FileMount

| Field | Type | Notes |
|---|---|---|
| `name` | string, required | Directory under `/etc/oss-files`; lowercase letters, digits and `-`, up to 42 characters. |
| `secretRef` / `configMapRef` | `{name}` | Exactly one. |

### Plugin

| Field | Type | Notes |
|---|---|---|
| `name` | string, required | Directory under `/etc/oss-plugins`; `^[a-z][a-z0-9_-]{1,40}$`. |
| `image` | string, required | Pinned by digest. Files under `/plugin/`. |

### Pool

| Field | Type | Notes |
|---|---|---|
| `zones` | list of [Zone](#zone), 1 to 16, required | Keyed by `name`. |
| `resources` | ResourceRequirements, required | Must request CPU and at least 768Mi of memory. The node's memory budget is 75% of the request. |
| `pageCache.size` | quantity | Disk page-cache tier. Default 1Gi, at least 1Mi. With a `Persistent` volume it can grow but not shrink. Refused in storage mode EBS. |
| `pageCache.volume.type` | `EmptyDir`, `Ephemeral` or `Persistent` | Where the tier lives: the Pod's `data` volume (default), a generic ephemeral volume, or a claim per slot kept across Pods. See [Keep page caches across restarts](../guides/cache-volumes.md). |
| `pageCache.volume.storageClassName` | string | Class of `Ephemeral` and `Persistent` volumes, which must bind `WaitForFirstConsumer`; unset, the cluster's default. A `Persistent` cache keeps it. |
| `localCopies.size` | quantity | In storage mode EBS, this pool's disk size instead of `storage.localCopies.size`. |
| `nodeSettings` | map | Layered over the instance's `nodeSettings`. |
| `minReadySeconds` | integer, 0 to 3600 | Default 30. |
| `nodeSelector` | map | Added to the zone affinity. |
| `tolerations` | list, up to 32 | Added to the Pods'; 60 s not-ready and unreachable tolerations are added unless yours match. |

### Zone

| Field | Type | Notes |
|---|---|---|
| `name` | string, required | The exact `topology.kubernetes.io/zone` value: letters, digits, `-`, `_`, `.`, up to 63 characters. |
| `replicas` | integer, 0 to 1000, required | Node Pods in the zone. |
| `minServing` | integer, default 0 | The zone's floor, 0 to `replicas`. Also the zonal PDB's `minAvailable`. In storage mode EBS it must be below `replicas`, since a roll restarts Pods in place, and one instance-wide PDB with `maxUnavailable: 1` replaces the zonal ones. |

## status

| Field | Notes |
|---|---|
| `observedGeneration` | The generation the status describes. |
| `revision` | One hash of the pools' revisions: it changes when either pool's does. |
| `credentialsUID` | UID of the S3 credentials Secret the revisions were computed from. |
| `ingest`, `search` | `revision`, the pool's: the hash of everything fixed when one of its Pods starts, and Pods with another are rolled; `summary`, ready/desired as `kubectl get` prints it; `desired`, `ready`, `updated`, and the same per zone. |
| `clusterSettings` | `generation` and `hash` last applied, and the owned `keys` (up to 512). |
| `membership` | `kubernetes` once that provider's settings are persisted. |
| `storage` | `mode: EBS` once the mode's read-at-start settings are persisted; `enabled` once `serverless.storage.ebs.enabled` is, and kept from then on; `quorumLogBytes`, the quorum log cap persisted with the mode. |
| `store.prefix` | The key prefix in use, recorded on the first pass. Write it down before deleting an instance whose data a new one may need. |
| `conditions` | `Ready`, `Progressing`, `Degraded`, `ClusterSettingsApplied`, and `StorageReady` and `Evacuation` in mode EBS. See [Status and conditions](../guides/status.md). |

## Printed columns

`kubectl get oss` prints `Ready`; `Step`, the `Progressing` reason (the step a rollout is on, `Complete` once settled, or what stops it, such as `InvalidSpec`); `Ingest` and `Search`, each pool's ready Pods out of its desired count; and `Age`. `-o wide` adds `Revision` and `Prefix`.

Back to the [Reference](../reference.md).
