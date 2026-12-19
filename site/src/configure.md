# Configure an instance

Everything about an instance is in its spec, and each field either replaces Pods or does not. As a rule, anything the node reads only at start is node configuration and rolls the fleet, and operational knobs belong in `clusterSettings`, which never restart a node. This page maps each part of the spec to its guide.

| Part | Field | Rolls Pods | Guide |
|---|---|---|---|
| Image | `image` (by digest) | yes | [Upgrade, scale, rotate and delete](guides/day-two.md) |
| Store | `store.s3` | endpoint and credentials Secret yes; bucket and region cannot change; `prefix` set or removed, never changed in one step | [Store and credentials](guides/store.md) |
| Node settings | `nodeSettings`, pool `nodeSettings`, `secretSettings`, `files` | yes | [Node and cluster settings](guides/settings.md) |
| Cluster settings | `clusterSettings` | no | [Node and cluster settings](guides/settings.md#cluster-settings) |
| Pools | `ingest`, `search`: zones, resources, `pageCache`, `minReadySeconds`, `nodeSelector`, `tolerations` | resources, page cache and placement yes (every pool); replicas and `minReadySeconds` no | [Resources and placement](guides/placement.md) |
| Security | `security.adminSecretRef` | yes | [Security](guides/security.md) |
| Listeners | `edge`; `edge.tls.plainHTTP` | yes; `plainHTTP` no | [Listeners](guides/edge.md) |
| Network policy | `networkPolicy` | no | [Security model](learn/security-model.md#recommended-networkpolicy) |
| Membership | `membership` (set once) | once, after the first boot | [Kubernetes membership](guides/membership.md) |
| Plugins | `plugins`, `pluginPolicy` | yes | [Plugins](guides/plugins.md) |

Two guides cover choices that span the spec: [Capacity, limits and scaling](guides/capacity.md) for topology and Pod size, and [Connect clients](guides/clients.md) for reaching the Services.

## How the spec is checked

Most mistakes are refused by the API server before anything runs: CEL rules reject an owned setting key, a cluster setting in `nodeSettings`, a tag instead of a digest, duplicate edge ports, `minServing` above `replicas`, or less than 768Mi of memory. What CEL cannot see, the operator checks on its first pass and reports as `Ready=False` with reason `InvalidSpec`: an instance name that is not a DNS label of at most 42 characters starting with a letter, `membership: kubernetes` without an ingest pool, an object-valued cluster setting, a `store.s3.prefix` other than the one a running instance uses, an unknown `serverless.node.*` key, a key that is both a value and a group, an unclosed `${` or a `${VAR}` the Pod does not define, a `serverless.membership.*` cluster setting, and a malformed plugin policy. Each of these would otherwise stop the node at boot. A second instance on the same bucket and an overlapping prefix as one already running in the namespace, or one adopting a prefix while a deleted instance's Pods still stop, waits with reason `PrefixInUse` and is checked again every 30 s.

The full field list is in [API: OpenSearchServerless](reference/api.md). Back to the [overview](introduction.md).
