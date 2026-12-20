# Rust-only operator

Status: accepted and built (2026-12-18). Owner decision: the operator runs only the Rust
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
| Zone awareness | `node.attr.zone` (read since opensearch-serverless PR 2104; `OSS_NODE_ATTR_ZONE` is a deprecated fallback) |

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
  Service renderers, and the envtest harness. (As built, the controller
  needed neither `pkg/podlifecycle` nor `internal/placement`; both were
  deleted with the rest.)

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
    s3:                                          # bucket and region cannot change
      bucket: b
      region: us-east-1
      endpoint: https://s3.us-east-1.amazonaws.com   # required by oss-node today
      credentialsSecretRef: {name: s3}           # immutable Secret: access-key-id, secret-access-key
  membership: s3-lease                           # or kubernetes; cannot change
  nodeSettings: {}                               # opensearch.yml keys for every node, string values
  secretSettings:                                # node settings whose values are secret
    serverless.node.security_ldap_bind_password: {secretRef: {name: ldap}, key: password}
  clusterSettings: {}                            # JSON values, persisted through PUT _cluster/settings
  edge:                                          # optional extra listeners
    tls: {port: 9443, secretRef: {name: edge-tls}, clientCASecretRef: {name: ca}}
    h2c: {port: 9201}
    grpc: {port: 9202}
    h3: {port: 9443}                             # UDP, uses the tls certificate
  files:                                         # Secrets or ConfigMaps, read-only at /etc/oss-files/<name>
    - {name: ldap-ca, secretRef: {name: ldap-ca}}
  security:                                      # present = native security plugin on
    adminSecretRef: {name: admin}                # username, password-hash (bcrypt), password
  plugins:                                       # optional, OCI digests
    - {name: my-plugin, image: registry/p@sha256:...}
  ingest:
    resources: {...}                             # CPU and >= 768Mi memory requested
    pageCache: {size: 4Gi}                       # emptyDir sizeLimit and page_cache_bytes
    #  volume: {type: Persistent, storageClassName: gp3}  # or Ephemeral; see Page cache volumes
    nodeSettings: {}                             # per-pool overrides
    zones: [{name: us-east-1a, replicas: 2, minServing: 1}]
    nodeSelector: {}
    tolerations: []
  search: {...}
status:
  observedGeneration: 3
  revision: 7c1e...                              # hash of the rendered node config
  ingest: {ready: 2, desired: 2, updated: 2, zones: [{name: us-east-1a, ...}]}
  search: {...}
  clusterSettings: {generation: 3, keys: [a.b, c.d]}   # keys this operator owns
  conditions: [Ready, Progressing, Degraded, ClusterSettingsApplied]
```

Prometheus scraping is always on: every Pod carries the `prometheus.io`
annotations for `/_prometheus/metrics`, so the API has no switch for it.

### Rules

- **Node config is a file, not env.** The operator renders `opensearch.yml` into
  a ConfigMap per pool and revision. It mounts the file (found through `OPENSEARCH_PATH_CONF`), and passes Pod-specific
  values (`node.name`, advertise address, `node.attr.zone`) with `-E`. Secrets
  reach the node as env references and are named in the file through `${VAR}`
  substitution, so no secret value is stored in a spec, a ConfigMap or the
  status. It sets no `OSS_*` variable.
- **Operator-owned keys.** `node.name`, `cluster.name`, `node.attr.zone`,
  stock's `network.host`, `http.host`, `http.port`, `transport.host` and
  `transport.port`, `serverless.node.roles`, the addresses, the edge listener
  addresses and certificates, the store keys (`serverless.node.store` and
  `serverless.node.s3_*`), `memory_bytes`, the page-cache directory and size,
  the plugins directories, the security admin keys, and everything under
  `path.` and `force.` belong to the operator. `force.` is refused because the
  node moves a `force.<key>` over `<key>`. Edge tuning keys such as
  `edge_threads` pass. `api/v1alpha2/owned.go` holds the list and a test holds
  the CEL rules to it.
- **Node settings are node-local.** Every `serverless.*` key the node reads
  from `opensearch.yml` is under `serverless.node.` or is
  `serverless.membership.k8s.*` (which the operator owns). Any other
  `serverless.*` key, such as `serverless.store.get_hedge.enabled` or
  `serverless.membership.poll_ms`, is a registered cluster setting and the
  node refuses to boot with it in the file, as it does for `index.*`. The API
  server refuses those keys in `nodeSettings` and `secretSettings`, and points
  to `clusterSettings`. It also refuses a key set both plainly and as a
  secret. The operator checks every `serverless.node.*` key against the node
  settings table of the oss-node revision it was built and tested with, and a
  rendered key set for any key that is both a value and a group (`foo` with
  `foo.bar`, across instance, pool and operator keys), and values for an
  unclosed `${` or a `${VAR}` the Pod does not define, and reports
  `InvalidSpec`, since each would stop the node at boot. Other keys pass through, and the node
  logs any it ignores.
- **Path-style addressing.** The node's S3 client always addresses the bucket
  by path, so the API has no switch for it.
- **Derived values.** `serverless.node.memory_bytes` is 75% of the Pod's memory
  request. The page-cache directory is an `emptyDir` whose `sizeLimit` and
  `page_cache_bytes` come from `pageCache.size` (1 GiB by default).
  `plugins_state_dir` is a writable `emptyDir`.
- **Files and secrets.** `files` mounts each Secret or ConfigMap read-only at
  `/etc/oss-files/<name>`, so file-valued settings (LDAP CA, SAML metadata,
  Kerberos keytab) can name a path. The fixed directory means no mount can
  cover the node's own paths or another mount. `secretSettings` turns each
  value into an env reference plus a `${VAR}` in the rendered file. A value in
  `nodeSettings` can name any Pod env variable as `${VAR}`, the S3 keys
  included; whoever can edit the instance can already mount any Secret of the
  namespace, so this adds no access.
- **Node config changes roll Pods.** A change to `nodeSettings`, `files`,
  `edge`, `security` or the image makes a new revision and replaces Pods.
  Operational knobs belong in `clusterSettings`, which never roll Pods.
- **Operational knobs are cluster settings.** `clusterSettings` is applied with
  `PUT _cluster/settings` (persistent) through the ingest Service after the
  first ingest Pod is ready, and again when it changes. Values are JSON.
  `serverless.membership.*` keys are refused with `InvalidSpec`, since they
  follow `spec.membership`; the controller checks this because CEL cannot read
  JSON-valued maps. Status records the
  generation applied and the keys the operator owns. A key the operator owned
  and the spec no longer names is reset to `null`. Keys it never owned are
  left alone. With the security plugin on, the call uses the admin
  credentials from `security.adminSecretRef`. When the call fails, the
  instance reports `ClusterSettingsApplied=False` with the reason, and the
  operator retries every 30 s. Pods keep serving, and `Ready` reflects the
  Pods only. The operator sends a PUT only when `clusterSettings` differ from
  what it last applied (a hash in status), on a pass that creates or deletes
  no Pod, and never polls, so a change made through the API directly stays
  until `clusterSettings` change again: each PUT is a cluster-state write to
  the store. Before each PUT it records every key it is about to set as owned,
  so a key whose PUT outlived a lost status write is still reset later. Status
  holds up to 512 owned keys, the spec's 256 and as many awaiting a reset; if
  failed attempts would leave more, the operator first sends a PUT that only
  resets the dropped keys. After a failure it waits 30 s before the next PUT,
  however often the instance is reconciled meanwhile. The node accepts unknown
  keys and does not check every value at PUT time, so a typo is persisted as
  written.
- **Instance prefix.** The store base is `spec.store.s3.prefix`, or
  `<instance-uid>/` when unset, so two instances can share a bucket without
  sharing state. The prefix in use is recorded in `status.store.prefix`. See
  "Adopting data and network defaults" below.
- **Zones.** Each zone in a pool is a group with its own replicas and
  `minServing` floor, a zonal PDB and hard zone affinity, as in v1alpha1. The
  node is told its zone with `node.attr.zone`.
- **Rollouts.** A new revision is rolled out ingest pool first, one Pod at a
  time across its zones, because a draining writer hands its shards off.
  Once no writer is draining, the search zones roll side by side, each with
  one Pod in flight under its own floor and drain rule: readers own nothing.
  For each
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
- **Security.** `security.adminSecretRef` names an immutable Secret with
  `username`, `password` and `password-hash` (bcrypt). The node gets the user
  and the hash; the operator and the Pod's lifecycle helper use the user and
  password. The operator pins the Secret's UID in the revision, as it does the
  S3 Secret, so replacing it rolls Pods. It checks the password against the
  hash once per Secret UID and reports `CredentialsUnavailable` on a mismatch,
  which would otherwise leave new Pods unready behind a 401. The node's security plugin guards
  `/_serverless/ready` and `/_serverless/drain`, so with security on the
  readiness probe is an exec probe running `oss-rust-drain ready` (basic auth
  from the Pod env) instead of an HTTP GET, and the preStop drain sends the
  same credentials. The helper ships in the node image at
  `/usr/local/bin/oss-rust-drain`; it refuses an unknown command without a
  request, so a mistyped probe can never drain the node, and both sides take
  its command and env names from `internal/rust/lifecycle`. Checked on k3s with RustFS (provisional):
  Pods turn Ready through the exec probe, a wrong password gets 401, the
  settings PUT is applied with auth, and a deleted Pod drains (its probe then
  reads 503) with no failed preStop hook.
- **Edge.** Checked on k3s with RustFS (provisional): HTTPS on the tls port
  (HTTP/2, 401 without credentials when security is on), h2c, gRPC health
  over TLS (gRPC uses the tls listener's certificate when tls is set) and the
  h3 UDP socket bound. The edge reserves its buffers from the node's
  request-body pool at start: with default limits, gRPC plus h3 asked for
  184 MiB, and a 1Gi memory request left the pool 154 MiB, so the node exited;
  2Gi booted. The CRD documents this rather than refusing it, since the edge
  limits are node settings.
- **Crashing Pods.** The node prints why it refuses a configuration and exits.
  The container's termination message falls back to the log tail, and while a
  Pod at the current revision is crash-looping (down now after a non-zero
  exit), `Progressing` and `Ready` name it with its restart count and exit
  code. They quote the last line only when it is one of the node's own
  `opensearch-serverless node:` refusals, without control characters and cut
  to 300 bytes; for OOMKilled and similar they give the reason instead. Status
  is readable by more users than Pod logs, so a node refusal that echoes a
  setting value would show it there. Follow-up: check that the node's boot
  refusals never quote a value, and pin that with a node-side test.
- **Plugins.** `pluginPolicy` is the node's plugin policy, rendered compact
  into `serverless.node.plugins`; `plugins` lists digest-pinned images that
  carry native libraries under `/plugin/`. A first init container from the
  node image puts the static `oss-rust-drain` in a shared volume, and one
  init container per plugin runs it inside the plugin image (`copy /plugin
  /out`), so the image needs no tool and none of its code runs; regular files
  only, world-readable, symlinks refused, 512 MiB per plugin, each file
  renamed into place so a restarted init container's copy succeeds. The node mounts each at
  `/etc/oss-plugins/<name>/` read-only and checks each library's sha256 or
  signature itself before loading. The operator checks only what the node
  would refuse at start or what only the spec can tell: 256 KiB, the
  `{"plugins": [...]}` shape, 64 entries, unique ids, each library under a
  listed plugin's directory with a sha256 or a signer, and every listed image
  used. WASM modules come from the store and gRPC plugins name an endpoint,
  so neither needs an image. A policy change rolls Pods. Decision by two
  independent reviews, both for init-container copies over image volumes
  (feature gate off by default through 1.33), the Java-era ORAS installer
  (bypasses kubelet pulls and pull secrets, adds a second trust root) and
  `files` mounts (1 MiB, too small for a library). Checked on k3s with RustFS
  (provisional): the echo test library loaded as a ready native plugin. The
  node's loader reads its private-copy and crash-marker directories from
  `OSS_PLUGINS_DIR` and `OSS_PLUGINS_STATE_DIR` directly, not from
  `serverless.node.plugins_dir`, so the operator sets those node-local
  variables to directories on the bounded data volume; the node should read
  the settings (follow-up). The policy may not hold `${`: the node expands it
  from the Pod's environment, which holds credentials.
- **Membership.** With `kubernetes`, the operator creates a headless Service
  that publishes not-ready addresses and has a port named `transport`. It also
  creates a ServiceAccount with a Role to get, list and watch EndpointSlices
  for the Pods. `serverless.membership.provider`,
  `serverless.membership.kubernetes.service` and
  `serverless.membership.kubernetes.pod_name_is_node_id` are cluster settings
  the node reads once at start from the bucket's register, and nothing can
  write them before a node runs. So the first Pods boot on the default
  s3-lease provider; once an ingest Pod is ready the operator persists the
  three settings with the instance's other cluster settings, records
  `status.membership: kubernetes`, and that enters the revision, so every Pod
  rolls once onto the kubernetes provider. The ServiceAccount, Role and
  RoleBinding are created before any Pod and before that PUT, because a node
  told to use the provider without access refuses to boot. A fleet mixing
  providers during the roll is safe: the provider only adds hints to the
  lease reads every node runs anyway. The provider gives faster discovery;
  the code does not show it cutting lease reads, so it is not a cost saving.
  Decision by two independent reviews, both for boot-then-roll over writing
  the register from the operator (a second writer of the node's format), an
  offline node subcommand run as a Job (a node change and a Job lifecycle to
  save one roll of an empty fleet), or leaving it unsupported. Checked on k3s
  with RustFS (provisional): the instance rolled once, the nodes log
  `seam membership runs kubernetes`, and writes and searches work.
  The image must be built with the node's `kubernetes` feature: on one
  without it every rolled Pod refuses to boot (the crash message says why),
  and recovery is a manual `PUT _cluster/settings` resetting the three keys
  to null through a node that still runs. A lost `status.membership` (a
  status rewrite or restore) rolls the fleet twice: back to the s3-lease
  revision, then forward after the repeat PUT. kubernetes needs an ingest
  pool; without one the operator refuses the spec.
- **Deletion** removes Pods, Services, PDBs, ConfigMaps and the runtime
  ServiceAccount, Role and RoleBinding. It never touches the bucket or the user's Secrets.
  The prefix stays in the bucket. Removing it is the platform's job and is
  documented; a new instance created with `store.s3.prefix` set to it runs on
  that data again.

### Kept and dropped

Operator RBAC adds ConfigMaps, ServiceAccounts, Roles and RoleBindings in the
watched namespace. The node features without operator wiring today (replication,
ML runtimes, notifications, geospatial hosts) pass through `nodeSettings` and
`files`.

Kept from v1alpha1: per-zone floors and PDBs, placement by `nodeSelector` and
tolerations, immutable-Secret UID pinning, digest-pinned images, and the
envtest harness. Named node profiles and free-form affinity are dropped until
someone needs more than a node selector.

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
   membership provider (RBAC for EndpointSlices), OCI plugins (init containers
   copying files out of digest-pinned images), Prometheus scrape annotations.
6. Delete v1alpha1, the Java controller, `internal/java`, `internal/rollout`,
   `internal/security`, `internal/tlsconfig`, `internal/plugins` (Java
   packaging), `java/`, the Java runtime images and tools, and the Java docs.
   Update the site. Done: the module now holds `api/v1alpha2`,
   `internal/rust`, `cmd/oss-operator`, `cmd/rust-drain`, `config/rust`, the
   generated CRD, the node image definition and the PR footer tool; the other
   packages, the Java design, plan and research docs, the Java runtime and
   the release tooling are gone (they remain in git history). Kept from the
   Java era only what the Rust path uses; `pkg/podlifecycle` went too, since
   nothing here imports it.
7. A CI smoke that boots the operator and a Rust instance on kind or k3s with
   RustFS, against the current `oss-node`. Done: `tools/smoke.sh` installs
   the CRD and operator on the current context, makes immutable Secrets,
   applies a secured instance (one ingest, one search Pod), waits for Ready,
   checks that an anonymous request gets 401, writes a document and searches
   for it. `.github/workflows/smoke.yaml` runs it on kind with a local
   registry and RustFS 1.0.0 by digest, building oss-node (reader, writer,
   coordinator) from opensearch-serverless main or a given ref, on main
   pushes, nightly, by hand and on pull requests that change the controller,
   API, images, manifests or the smoke. The write goes through the ingest
   Service and the search through the search Service. Every pull request
   builds the operator image and the node image's helper stage, renders
   `config/rust` and lints the script. The script passed on the sandbox k3s. Its first reruns, which
   deleted and recreated the admin Secret under the same name while the
   previous run's Pods were still terminating, started new Pods on the old
   password (the kubelet caches immutable Secrets), so every request got 401
   and then 429. The script now names each run's Secrets apart, and the
   configure guide says to rotate by a new Secret name.

The operator always passes `node.attr.zone` with `-E`, and the node reads its
zone from it. It sets no `OSS_NODE_ATTR_ZONE`, which the node would only warn
about as deprecated.

### API review (slice 1)

Two independent reviews of the first v1alpha2 draft both asked for fixes
before merge, and agreed on the main ones: the owned-key rule refused edge,
membership and store tuning keys while missing `force.` and stock's listen
address keys; mount paths could cover the node's own directories or each
other; map keys and zone names were unchecked; pools as a map of structs went
against API conventions. The API now names owned keys exactly, refuses
`force.` and the stock address keys, mounts files under a fixed directory,
checks setting keys, zone names, bucket, region and endpoint, makes bucket and
region immutable, adds an HTTP/3 listener, enforces the CPU and 768Mi memory
request, refuses a key set both plainly and as a secret, splits pools into
`ingest` and `search` fields with zones as a list, and takes cluster settings
as JSON values so lists and numbers need no later change.

A second round on the revised API split: one review said merge, with a few
cheap tightenings (status pools as `ingest`/`search` fields with zone lists,
membership immutable, a page-cache floor, plugin names as the node's ids);
the other said fix first, because `serverless.store.*` and
`serverless.membership.*` are registered cluster settings that stop the node
at boot when they appear in `opensearch.yml`, and `pathStyleAccess` had no
node setting behind it. Both sets of points are taken: node settings now
refuse `serverless.*` keys outside `serverless.node.` and `index.*` keys,
`pathStyleAccess` is gone, and the tightenings are in.

The two reviews disagreed, so a third decided: merge. It found no bug left
and suggested a stricter key pattern (no empty segments), which is in, and
controller checks for keys that are both a value and a group and for bad
`${VAR}` placeholders, which the rules above now list.

### Controller follow-ups (slice 2 review)

- Registered stock cluster settings (such as `search.max_buckets`) in
  `nodeSettings` were thought to stop the node at boot. Checked against the
  node: every key it registers is `serverless.*` or `index.*`, which the CRD
  already refuses outside `serverless.node.`; a stock key such as
  `search.max_buckets` is not registered, and the node logs it as ignored. No
  table is needed while that holds.
- A Pod stuck terminating (a lost node, a finalizer) held the rollout at
  `WaitingForDrain`. Fixed: see Failure handling.
- One revision covered the whole instance, so a search-only change drained
  every writer. Fixed: each pool has its own revision over the shared inputs
  and its own file, resources and placement; `status.revision` is one hash of
  both. Two reviews chose this over keeping one revision; ingest still rolls
  first when a shared input changes. The new hash rolls every Pod once on
  operator upgrade.
- `$(POD_IP):9300` is malformed on IPv6 clusters.
- An `InvalidSpec` pass left `Progressing` as it was. Fixed: `InvalidSpec` and
  `CredentialsUnavailable` set `Progressing` false with the same reason; the
  pool counts stay those of the last pass that could plan.
- Rollouts went one Pod at a time across the instance. Search zones now
  roll side by side (see Rollout speed); a zone of hundreds of readers still
  takes hours.

### Security follow-ups (slice 5a review)

- The settings PUT sends the admin password as basic auth over plain HTTP on
  9200 inside the Pod network, as any client of the node's plain listener
  does. Send it over the edge TLS port when `edge.tls` is set, or ship a
  NetworkPolicy limiting 9200 to the operator, peers and clients.
- Replacing the admin Secret with a new password switches the operator at
  once while old Pods still hold the old hash, so settings PUTs can get 401
  until the roll ends. It converges through the 30 s retry; holding the PUT
  until every ingest Pod is at the current revision would avoid the noise.
- The password reaches the node container's environment for the helper, so
  `pods/exec` can read it. A file mount readable only by the helper's user
  would not help while both run in one container.
- `status.credentialsUID` records only the S3 Secret; the admin pin shows
  only through `status.revision`.

## Failure handling

Each row is a failure, what the operator does, and the test that proves it.
`envtest` tests are in `internal/rust`; `e2e` scenarios run on the two-zone
kind cluster in `smoke.yaml` with Chaos Mesh, with a writer running and every
acknowledged write checked at the end.

| Failure | Behaviour | Proof |
|---|---|---|
| Pod killed, container killed | Kubelet restarts a killed container; the operator recreates a deleted Pod | e2e 1-3 |
| Node process frozen or silent | `oss-rust-drain live` fails after 12 x 10 s; the kill gets a 10 s grace because a silent node cannot drain | e2e 4, `TestANodeThatStopsAnsweringIsRestarted` |
| Owned objects or the operator deleted | Recreated on the next pass; an edited Service selector is put back | e2e 5, `TestReconcileRecreatesWhatSomeoneDeleted` |
| Operator killed mid-rollout | The plan is recomputed from Pods and the revision; the roll finishes | e2e 6, `TestReconcileRollsPastAPodLostWithItsNodeAcrossAnOperatorRestart` |
| Store unreachable, peers partitioned | No restarts (liveness passes on any HTTP answer, 503 included); writes resume | e2e 7-8 |
| Worker node lost or frozen | Pods leave after 60 s (`not-ready`/`unreachable` tolerations); a Pod still terminating a minute past its deadline is lost and no longer holds a drain or a roll | e2e 9-10, `TestPlanWaitsForADrainUntilAMinutePastItsDeadline` |
| Zone lost | The unschedulable group is skipped (and its outdated unready Pods retired) while the other groups roll; no create/delete churn in the dead zone; status names the zone | e2e 11, `TestReconcileRollsTheLiveZoneWhileAnotherHasNoNode`, `TestPlanSettlesADeadZoneWithoutChurn` |
| Pod cannot start (image, Secret, scheduling) | Status gives the reason, cleaned and capped at 300 bytes | `TestCrashingReportsWhyAPodCannotStart` |

Decisions (two independent reviews each):

- Liveness at 10 s x 12 rather than x 6: a store outage makes every node
  answer 503, never silence, but a slow REST pool under an outage must not
  restart the fleet. Both reviews agreed.
- Lost after one minute past the deletion deadline, not at once: a slow drain
  is not a dead node. Both reviews agreed.
- The new probe needs the `live` helper in the node image. Reviewer A wanted
  a gate refusing an old image; reviewer B accepted documenting the order; a
  third review sided with B (2-1): upgrade the node image before the
  operator, as `runtime/README.md` says.

Follow-ups:

- The node answers `/_serverless/ready` from the REST worker pool, so a
  saturated pool looks silent. A probe port outside the pool would separate
  overload from a hang.
- A partitioned-but-alive writer next to its replacement (two writers on one
  log) is fenced by conditional create in the node; no e2e scenario drives it.
- Slow store (latency, not loss), CPU and memory stress (StressChaos), and an
  operator plus node image upgrade under load are not yet scenarios.

## Reconcile cost

Measured in envtest by `TestOperatorAPICost`, which runs the manager as
`main` does and meters every API request: ten small instances, then 90 Pod
status updates of the kind kubelets send all day.

| | Before | After |
|---|---|---|
| Pod LISTs during the status churn | 100 | 0 |
| Secret GETs during the status churn | 100 | 0 |
| Bytes read during the status churn | 1.7 MB | 0 |

Each pass used to read every Pod of its instance and its Secrets past the
cache, so a fleet's own probes cost a LIST per status change, growing with
Pods per instance. Now:

- Passes plan from the cache. A pass whose plan creates or deletes a Pod
  plans again from a direct read and makes the change that one calls for, so
  a cache however far behind (a broken watch, an API server restart) never
  creates or deletes a Pod by itself. That costs one LIST per Pod change.
- The cache holds only objects carrying the instance UID label, which every
  read selects on too; the operator puts back that label if someone removes
  it from a ConfigMap, Service or PDB. A create that finds its name taken
  reads the object directly and checks its owner.
- The pinned Secrets are re-read on the first pass 30 s (`recheckEvery`)
  after the last read, on any spec change, before each Pod create, and after
  a failed create. The node's membership access (ServiceAccount, Role,
  RoleBinding) is checked on the first pass 30 s after the last check and
  after a failed create; an edited Role or RoleBinding is put back, and a
  RoleBinding whose roleRef was changed is deleted and recreated, since
  roleRef cannot be edited; in between, a node listing EndpointSlices gets
  403 and retries. Rotating by a new name
  (the configure guide) is seen at once. A Secret replaced under the same
  name is seen on the first pass 30 s later, and until then a settings PUT
  may still send the old admin password.
- `--workers` (default 4) reconciles instances in parallel, so one slow
  settings PUT (up to 10 s) no longer holds every other instance.
- What a pass remembers per instance, Secret values included, is dropped
  when the instance is gone or recreated under its name.

Review (two independent reviews): both found that the first version, which
trusted the cache once 30 s had passed after its own change, could create a
Pod twice behind a stalled watch; the direct re-plan above replaced it. Both
also found the name-label selector could hide a relabelled Pod from the cache
but not from direct reads; both readers now select on the instance label.

## Rollout speed

A rollout replaced one Pod at a time across the whole instance, so its
length was the sum of every Pod's boot, `minReadySeconds` and drain. Search
zones now roll side by side: a pass makes the first change any search zone
is ready for and waits only when every one of them is waiting. Ingest keeps
rolling one Pod at a time and first, and the search zones start only once no
writer is draining. Each zone keeps its surge-then-retire order, its
`minServing` floor and its one-drain rule, so no zone has fewer settled Pods
than before; a zone with no schedulable node stands aside as before. That
includes an ingest zone: when a writer's surge Pod cannot be scheduled, the
search zones roll while that zone still has outdated writers. Groups of zones
removed from the spec keep their role's place: every ingest group comes
before every search group.

Decision (two independent reviews, both chose this over keeping rollouts
serial or adding a surge field now): readers hold no shards, so parallel
reader drains move no data and the S3 requests of warming new readers are
the same in total, only sooner. A per-pool `maxSurge` for search, which a
zone of hundreds of readers needs, is the next step; it is a setting with a
measured downside (many cold readers at once, a burst of GETs) and waits for
a measurement of this change on a real cluster.

## Adopting data and network defaults

A review of the doc site as a newcomer found that a deleted instance could
not be brought back onto its data (the base was always the UID), that plain
HTTP on 9200 stayed on the role Services with `edge.tls` set, and that the
operator kept no NetworkPolicy while transport on 9300 is signed but not
encrypted.

- **`spec.store.s3.prefix`** (optional, `^[A-Za-z0-9][A-Za-z0-9._-]*(/...)*/$`,
  at most 256). Unset renders the same `<uid>/` base as before, so no revision
  changes and no Pod rolls on upgrade. CEL lets it be set or removed but not
  changed from one value to another; the operator refuses as `InvalidSpec`
  any value other than `status.store.prefix` on an instance that has recorded
  one, so a typo is removed and the instance goes on (the code review found
  that an immutable field would have wedged it for good). It holds back, as
  `PrefixInUse` checked every 30 s, the newer of two instances in the
  namespace on the same endpoint, bucket and an equal or nested prefix (the
  one already running wins, then the older, then the lower UID, so creation
  times of one-second resolution cannot flip it), and an instance adopting a
  prefix while Pods of a deleted instance are still stopping. The check reads instances from the cache and cannot see
  other namespaces or clusters. `cluster.name` stays the instance name:
  against the node binary on a file store, a node with another cluster name on
  the same base served the old documents and cluster settings and replayed an
  acknowledged but unpublished write (provisional).
- **`spec.edge.tls.plainHTTP`**: `Exposed` (unset) or `PodOnly`. PodOnly takes
  9200 off both role Services and sends the settings PUT to a Ready ingest
  Pod's IP, a different Pod each 30 s retry period. Not a revision input, and
  refused with `h2c`, which is clear text too. No
  default: a CRD default is applied to stored objects, so `PodOnly` would cut
  existing clients off on upgrade.
- **`spec.networkPolicy`** `{clients, metrics}`: absent keeps no policy; set,
  the operator keeps `<name>-nodes` (ingress only): the instance's Pods to all
  ports, the operator's Pods (`--operator-pod-labels`, in
  `--operator-namespace`) to 9200, `clients` (or
  any source when empty, so load balancers and host-network sources pass) to
  the client ports, `metrics` to 9200. Owned, cached on the instance label,
  put back when edited, removed when the field goes. Peers the API server
  would refuse are `InvalidSpec`, so a bad one never stops Pod work. RBAC gains
  `networkpolicies`; an operator without it cannot sync its cache, so
  `install.yaml` ships both together.
- Transport TLS is a node gap; the operator cannot add it.

Decision (two independent reviews agreed on the prefix field with status and
the overlap check, rejecting a name-derived default prefix, which would
silently attach staging and production on a shared bucket to the same data,
and a blocking finalizer, which stalls namespace deletion; both chose
`plainHTTP` opt-in for the CRD-default reason above). They split on the
NetworkPolicy default (on, locking transport for every instance, against
opt-in); a third review chose opt-in, because nodes run outside the operator
on the same bucket dial 9300 and would be cut off silently on an operator
upgrade, and no CNI measurement shows the default winning. Turning
`networkPolicy: {}` on by default waits for a kind test that refuses an
outside Pod on 9300.

## Page cache volumes

In S3 mode nodes stay cattle, but without local NVMe a replaced search Pod starts with a cold page cache and fetches its working set again. `pageCache.volume` (2026-12-19) lets a pool keep a network disk per Pod slot, so a replaced Pod reattaches it warm. EBS-mode support (stable per-node volumes for local copies and the state role) builds on the same slots and waits for feature/ebs-mode to merge.

- **Types.** `EmptyDir` (default, unchanged), `Ephemeral` (a generic ephemeral volume of a class, for local NVMe provisioners) and `Persistent` (a `ReadWriteOncePod` claim per role, zone and slot). Claimed types need a `WaitForFirstConsumer` class, checked before each create (`StorageClassNotZonal`; skipped without StorageClass read access).
- **Stable node id.** Placement is rendezvous hashing over node ids and node.name is the Pod name, so a disk is only warm for the node id that filled it. `Persistent` Pods are named `<instance>-<role>-<zone hash>-<slot>`; the lowest slot no Pod object holds (terminating and lost Pods included) is taken. Both design reviews named this the prerequisite.
- **Node side.** The operator sets `serverless.node.page_cache_keep: "true"` (node-local, opensearch-serverless PR 2100). A clean stop saves the tier's index after the node retires and releases its lease; the next start loads it when store, base, branch and key layout match, checks each page's CRC-32 on first read, and keeps only keys that name their blob. A crash starts empty. Tier at `/var/lib/serverless/cache/pages`, under the mount, with `fsGroupChangePolicy: OnRootMismatch`.
- **Slots and claims.** Slots `0..replicas` keep claims (the spare is where each roll's first surge goes); scale-down removes the highest slot; claims of surplus slots, removed zones or roles, or a pool no longer `Persistent` are deleted once no Pod mounts them (decided from a direct Pod read). A zone with zero replicas keeps none. A claim of another class or access mode is deleted and made again. A slot whose Pod waits two minutes unschedulable with a volume node affinity conflict gets new claims (`ReleasedStrandedVolume`). Grown claims are patched and the slot's Pod waits for the controller expansion (`WaitingForVolumeExpansion`); a refused patch stalls with `VolumeExpansionFailed`. CEL refuses shrinking and changing the class of a `Persistent` cache.
- **Claims per slot are a list** (`SlotClaims`), so EBS mode can add its local-copy volume to the same slots.
- **Measured** (k3s, local-path, S3 emulator, provisional): after a roll the slot's new Pod loaded 232 saved pages and served the same five searches with 0 bytes fetched from the store, against 3.7 MB cold.
- **Open:** checkpoints so a crash keeps warmth; skipping the slow-start ramp for a warm node; measuring gp3 and pd-balanced against S3 before recommending sizes; a force-deleted Pod's slot is reused while its old process may still run (the node's lease refuses a duplicate id while the old lease lives).

