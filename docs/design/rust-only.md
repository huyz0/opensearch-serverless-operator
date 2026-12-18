# Rust-only operator

Status: proposed (2026-12-18). Owner decision: the operator runs only the Rust
`oss-node` from huyz0/opensearch-serverless and exposes what that node offers.
The Java serverless shell is no longer a supported runtime.

## Why

The current operator was designed around the pinned Java shell. Most of its
32,000 lines of Go (18,600 of them in `internal/controller`) compensate for Java
limits: keystore and JVM inputs, Java
security-plugin accounts, peer and HTTP TLS rollovers by Pod replacement, Envoy
weighted cutover with signed evidence, writer-retirement receipts and warm-up
observers. The Rust adapter added on 2026-12-05 sits beside that machinery and
refuses all of it. It had never been booted: the first boot failed on a missing
page-cache size (fixed in PR 3).

The Rust node already does much of this work itself, and does it natively:

| Need | Rust node |
| --- | --- |
| Readiness and graceful stop | `GET /_serverless/ready`, `POST /_serverless/drain` |
| Shard ownership, takeover, fencing | S3 leases and conditional writes; no operator step |
| Joining without a cold-cache spike | slow-start ramp, hand-back, optional warm copy |
| Membership | `s3-lease` (default) or a `kubernetes` provider over a headless Service |
| Node configuration | `opensearch.yml`, `-E key=value`, the stock image's dotted env names (node-settings-file spec, #2067). Every `OSS_*` variable is deprecated |
| Operational settings | persisted cluster and index settings through `PUT _cluster/settings` |
| HTTPS, h2c, HTTP/3, gRPC | the edge: `serverless.node.edge_*` |
| Authentication and authorisation | the native security plugin: internal users, JWT, OIDC, SAML, LDAP, proxy, client certs, audit |
| Extensions | native (C ABI), WASM and gRPC plugin tiers, `serverless.node.plugins_dir` |
| Page cache | `serverless.node.page_cache_dir` and `_bytes`, plus heap and spill settings |
| Metrics | `GET /_prometheus/metrics` |
| Zone awareness | `node.attr.zone` (on feature/ebs-mode; not yet on main) |

## Decision: a lean v1alpha2 API and controller, then delete v1alpha1

Two ways were considered:

- **A. Strip Java out of the current controller in place.** The working Rust path
  stays green, but the controller (18,600 lines) and the `v1alpha1` status (about
  40 status types) are interleaved with Java concerns. Each slice would have to
  untangle shared files before it could delete anything, and the result would
  still carry a Java-shaped API.
- **B. Write a lean controller for a Rust-shaped `v1alpha2` API, beside v1alpha1,
  reusing the engine-neutral packages. Then delete v1alpha1, the Java controller
  and its helpers in one change.** The reused packages are `pkg/podlifecycle`
  (planner and executors), `internal/placement` (node profiles), the PDB and
  Service renderers, and the envtest harness.

**Chosen: B.** Two independent reviews both chose B. Java is spread through 70
of the controller's files and the v1alpha1 status. The Rust branch itself
reuses Java fields (the S3 Secret UID sits in the keystore annotation). The
reusable pieces are small and engine-neutral, and there are no users to
migrate. The main risk is losing safety behaviour in the rewrite. To guard
against it, the floor, PDB, identity and provisioning-hold tests are ported
with the code and seen to fail first. The reviews' corrections to the first
draft are folded in below: no IRSA (the node needs keys and an endpoint today),
edge TLS on its own port, file and secret settings, the drain budget,
slow-start, the ownership of cluster settings, membership RBAC, and operator
RBAC.

## v1alpha2 shape

```yaml
apiVersion: serverless.opensearch.org/v1alpha2
kind: OpenSearchServerless
spec:
  image: registry/oss-node@sha256:...           # digest-pinned
  store:
    s3:
      bucket: b
      region: us-east-1
      endpoint: https://s3.us-east-1.amazonaws.com   # required by oss-node today
      credentialsSecretRef: {name: s3}           # immutable Secret: access-key-id, secret-access-key
  membership: s3-lease                           # or kubernetes
  nodeSettings: {}                               # opensearch.yml keys for every node
  clusterSettings: {}                            # persisted through PUT _cluster/settings
  edge:                                          # optional extra listeners
    tls: {port: 9443, secretRef: {name: edge-tls}, clientCASecretRef: {name: ca}}
    h2c: {port: 9201}
    grpc: {port: 9202}
  files:                                         # Secrets or ConfigMaps mounted read-only
    - {name: ldap-ca, secretRef: {name: ldap-ca}, mountPath: /etc/oss/ldap}
  security:                                      # optional native security plugin
    enabled: true
    adminSecretRef: {name: admin}                # username, password-hash (bcrypt), password
    secretSettings:                              # node settings whose values are secret
      serverless.node.security_ldap_bind_password: {secretRef: {name: ldap}, key: password}
  plugins:                                       # optional, OCI digests
    - {name: my-plugin, image: registry/p@sha256:...}
  pools:
    ingest:
      resources: {...}
      pageCache: {size: 4Gi}                     # emptyDir sizeLimit and page_cache_bytes
      nodeSettings: {}                           # per-pool overrides
      zones: {us-east-1a: {replicas: 2, minServing: 1}}
    search: {...}
  metrics: {prometheus: true}
status:
  observedGeneration: 3
  revision: 7c1e...                              # hash of the rendered node config
  pools:
    ingest: {ready: 2, desired: 2, zones: {...}}
  clusterSettings: {generation: 3, keys: [a.b, c.d]}   # keys this operator owns
  conditions: [Ready, Progressing, Degraded, ClusterSettingsApplied]
```

### Rules

- **Node config is a file, not env.** The operator renders `opensearch.yml` into
  a ConfigMap per pool and revision. It mounts the file (found through `OPENSEARCH_PATH_CONF`), and passes Pod-specific
  values (`node.name`, advertise address, `node.attr.zone`) with `-E`. Secrets
  reach the node as env references and are named in the file through `${VAR}`
  substitution, so no secret value is stored in a spec, a ConfigMap or the
  status. It sets no `OSS_*` variable.
- **Operator-owned keys.** `node.name`, `cluster.name`, `serverless.node.roles`,
  the addresses and edge listeners, the store, the zone, `memory_bytes`, the
  page-cache directory and size, the plugins directories and the membership
  keys belong to the operator. Setting any of them in `nodeSettings` is refused
  before any Pod is created, and the instance reports `InvalidSpec`. The
  operator also checks every `serverless.*` key against the node settings
  table of the oss-node revision it was built and tested with. An unknown
  `serverless.*` key or a cluster setting would stop the node at boot, so it is
  refused the same way. Other keys pass through, and the node logs any it
  ignores.
- **Derived values.** `serverless.node.memory_bytes` is 75% of the Pod's memory
  request. The page-cache directory is an `emptyDir` whose `sizeLimit` and
  `page_cache_bytes` come from `pageCache.size` (1 GiB by default).
  `plugins_state_dir` is a writable `emptyDir`.
- **Files and secrets.** `files` mounts Secrets and ConfigMaps read-only, so
  file-valued settings (LDAP CA, SAML metadata, Kerberos keytab, edge
  certificates) can name a path. `secretSettings` turns each value into an env
  reference plus a `${VAR}` in the rendered file.
- **Node config changes roll Pods.** A change to `nodeSettings`, `files`,
  `edge`, `security` or the image makes a new revision and replaces Pods.
  Operational knobs belong in `clusterSettings`, which never roll Pods.
- **Operational knobs are cluster settings.** `clusterSettings` is applied with
  `PUT _cluster/settings` (persistent) through the ingest Service after the
  first ingest Pod is ready, and again when it changes. Status records the
  generation applied and the keys the operator owns. A key the operator owned
  and the spec no longer names is reset to `null`. Keys it never owned are
  left alone. With the security plugin on, the call uses the admin
  credentials from `security.adminSecretRef`. When the call fails, the
  instance reports `ClusterSettingsApplied=False` with the reason, and the
  operator retries with backoff. Pods keep serving.
- **Instance prefix.** The store base is `<instance-uid>/`, so two instances
  can share a bucket without sharing state.
- **Zones.** Each zone in a pool is a group with its own replicas and
  `minServing` floor, a zonal PDB and hard zone affinity, as in v1alpha1. The
  node is told its zone with `node.attr.zone`.
- **Rollouts.** A new revision is rolled out one Pod at a time across the
  whole instance: ingest pool first, then search, zone by zone. For each
  replacement the operator creates one surge Pod of the new revision. It waits
  until that Pod has been Ready for `minReadySeconds` (30 by default, to cover
  the node's slow-start ramp), then deletes the oldest Pod of the old revision.
  The surge Pod counts toward `minServing` only once it is past
  `minReadySeconds`. The zonal PDB still guards voluntary evictions by others.
- **Drain budget.** preStop posts `/_serverless/drain`, which answers after the
  node's drain settle, by default two thirds of the 60 s lease TTL. The grace
  period is 120 s.
- **Scale down** removes the newest surplus Pod in a zone, one at a time, and
  only while the zone stays at or above `minServing` without it. Drain and
  hand-back move its shards.
- **Certificate rotation.** The edge certificate Secret is mounted, and a change
  to it rolls Pods. A later slice may replace the roll with the node's
  certificate reload API (ADR 0145 in opensearch-serverless) once that is
  measured.
- **Membership.** With `kubernetes`, the operator creates a headless Service
  that publishes not-ready addresses and has a port named `transport`. It also
  creates a ServiceAccount with a Role to get, list and watch EndpointSlices
  for the Pods, and sets `serverless.membership.kubernetes.service`.
- **Deletion** removes Pods, Services, PDBs, ConfigMaps and the runtime
  ServiceAccount and Role. It never touches the bucket or the user's Secrets.
  The `<instance-uid>/` prefix stays in the bucket. Removing it is the
  platform's job and is documented.

### Kept and dropped

Operator RBAC adds ConfigMaps, ServiceAccounts, Roles and RoleBindings in the
watched namespace. The node features without operator wiring today (replication,
ML runtimes, notifications, geospatial hosts) pass through `nodeSettings` and
`files`.

Kept from v1alpha1: per-zone floors and PDBs, node profiles (dedicated hosts,
taints, tolerations), immutable-Secret UID pinning, digest-pinned images,
gated Pod creation with a provisioning timeout, and the envtest harness.

Dropped: the Java runtime and image tooling, keystore and JVM settings, Java
security reload, TLS rollover by Pod replacement (the edge reloads certificates
from the mounted Secret), Envoy weighted rollout and evidence signing, writer
retirement receipts, warm-up observers, emergency capacity and failback,
`OpenSearchServerlessOperation`, and the Java-only `cmd/` helpers. Each can come
back as a Rust-shaped feature when a measurement shows it is needed.

## Slices

1. This document and the `v1alpha2` types, CRD and admission rules (CEL), with
   envtest tests.
2. The controller: config rendering, Pods per role/zone, Services (client,
   per-role and headless peer), PDBs, status. It boots on k3s with RustFS, and
   index, write, search and Pod replacement work.
3. Rollout by revision, scale up and down, and deletion. Tested with envtest
   and a live replacement under load.
4. `clusterSettings` applied and reconciled through the API.
5. Features: HTTP TLS and h2c/gRPC, the security plugin, the kubernetes
   membership provider (RBAC for EndpointSlices), OCI plugins (reusing the
   installer init container), Prometheus scrape annotations.
6. Delete v1alpha1, the Java controller, `internal/java`, `internal/rollout`,
   `internal/security`, `internal/tlsconfig`, `internal/plugins` (Java
   packaging), `java/`, the Java runtime images and tools, and the Java docs.
   Update the site.
7. A CI smoke that boots the operator and a Rust instance on kind or k3s with
   RustFS, against the current `oss-node`.

The operator always passes `node.attr.zone`. Today's main node logs that it
ignores the key and starts. It takes effect when feature/ebs-mode merges zone
awareness into opensearch-serverless main.
