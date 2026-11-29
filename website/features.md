# Features

Start with the [support matrix](support.md) to see which combinations have
been exercised and which still need qualification.

## Placement and capacity

| Capability | How it works |
| --- | --- |
| Direct Pod management | The operator records the identity of the Pod it intends to create or replace and waits for the applicable guard before acting. Kubernetes schedules each Pod. |
| Per-zone capacity | Set `replicas`, `minServing`, and `warmSpare` independently for each search and ingest pool and zone. |
| Dedicated placement | A role capacity profile supplies labels, a taint, and a measured resource envelope. The operator can require separate hosts. |
| Warm search | Strict warm-up checks use process-local evidence. A Pod being Ready at the Kubernetes endpoint layer is a separate observation. |
| Disruption and recovery | The operator checks serving floors and PDBs for guarded actions and records operation progress so it can recover after restart. |

[Configure placement](guide/configure.md#size-and-place-each-role) ·
[Availability design](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/placement-and-recovery.md)

## Traffic and rollout

- Stable role Services give clients independent search and index destinations.
- Blue/green stages a compatible candidate with preview Services. Explicit
  operations promote or roll back the serving fleet. The development profile
  can retain a previous fleet for rollback.
- The weighted Envoy path uses per-fleet backend Services and evidence from
  the live proxy cohort before advancing a step.

[Promote and roll back](guide/rollouts.md) ·
[Traffic flow](architecture.md#traffic-paths)

## Runtime, TLS, and storage

- Startup options include per-role JVM sizing, settings, and supported
  sidecars. An explicit operation applies qualified live cluster settings.
- The platform supplies an exclusive remote-store bucket. A repository
  reference describes its endpoint and region. Java owns leases, shard
  ownership, and durable data.
- The secure development profile uses verified HTTPS and startup Basic Auth.
  The project has also exercised bounded certificate rotation and Basic Auth
  account changes. General authorization policy reload has its own support
  boundary.
- The OCI installer stages digest-pinned plugin bundles before a JVM starts.
  Qualification depends on the exact Java image, plugin artifact, and role.

[Configure the runtime and storage](guide/configure.md) ·
[Support and evidence](support.md)
