# Revisions and rollouts

Each pool has a revision, a 16-character hash of everything its nodes read when they start. When a pool's hash changes, every Pod of the pool labelled with the old one is replaced, each drained before it goes. Changes a running node can take, such as `clusterSettings`, are not in the hash and never replace a Pod.

## What is in a revision

- the node image
- the pool's own rendered `opensearch.yml`, resources, node selector and tolerations (so `nodeSettings`, `pageCache`, `edge` ports, `pluginPolicy` and the derived memory budget all count)
- the UIDs of the pinned Secrets: the S3 credentials and the security admin Secret
- the names of the Secrets and ConfigMaps behind `secretSettings`, `files` and the edge certificates
- the plugin images
- `membership`, and whether the Kubernetes provider has been persisted
- the operator's own Pod template version, so an operator upgrade that changes the Pod shape rolls the fleet once

A change to one pool's own settings, such as the search pool's resources or `search.nodeSettings`, rolls only that pool: writers do not drain for a reader change. A change every pool shares, such as the image, the instance-wide `nodeSettings` or a Secret, rolls both, ingest first. The operator's own Pod template version is shared too, and so is the shape of the hash: the operator release that split the revision per pool rolls every Pod once on upgrade.

`status.ingest.revision` and `status.search.revision` hold each pool's; `status.revision` is one hash of both, and `kubectl get oss -o wide` shows it.

## The order

```mermaid
flowchart TD
    A[new revision] --> B[ingest: one Pod at a time across its zones]
    B -->|no writer draining| C[search: every zone side by side, one Pod in flight per zone]
    C --> D[Progressing=False, Complete]
```

Ingest rolls first and one Pod at a time, because a draining writer hands its shards off. Once no writer is draining, the search zones roll in parallel: readers own nothing, so parallel reader drains move no data. A zone with no schedulable node stands aside and the others carry on; that includes an ingest zone whose surge Pod cannot be scheduled.

## One replacement

For each Pod it replaces, the operator:

1. Creates one surge Pod at the new revision in the same zone (`CreateRolloutSurge`).
2. Waits until that Pod has been Ready for `minReadySeconds`, 30 s by default, which covers the node's slow-start ramp (`WaitingForPodToSettle`).
3. Deletes an old-revision Pod, one that is not serving if there is one and otherwise the oldest, if the zone stays at or above `minServing` without it (`DeleteRolloutRetire`; otherwise `WaitingForFloor`).
4. Waits for that Pod's drain to finish before the zone's next step (`WaitingForDrain`).

The names in brackets are the `Progressing` condition's reasons, so `kubectl get oss` shows exactly which step a rollout is on.

## How long it takes

Per zone, a rollout takes roughly replicas x (boot + `minReadySeconds` + drain). Ingest zones add up; search zones overlap. The drain answers after the node's drain settle, by default two thirds of the 60 s lease TTL. A per-pool surge for search, for zones of hundreds of readers, is a planned setting that waits on a measurement of the burst of cold reads it would cause.

Back to [Architecture](../architecture.md).
