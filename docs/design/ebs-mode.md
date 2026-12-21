# Storage mode EBS

Status: built behind `spec.storage.mode: EBS`. It needs a node image built from
opensearch-serverless `main`, where EBS mode merged on 2026-12-20; the default
mode stays `S3`. The node side is documented on the server's doc site:
[EBS mode](https://huyz0.github.io/opensearch-serverless/site/ebs/index.html).

## What the node needs

The node's EBS mode keeps an `ebs` index's acknowledged writes and segments on
node disks instead of the bucket (node docs: `docs/how-to/ebs-mode.md`,
ADR 0900, ADR 0901). It is opt-in per index; hybrid indices, whose bucket keeps
every write, stay the default and are still served. From the operator it needs:

- a directory per node that survives restarts, `serverless.node.local_copy_dir`,
  holding copies of other nodes' commits and the node's quorum log replica, with
  `serverless.node.local_copy_bytes` as its budget;
- a stable node id: holdings records and quorum-log incarnations are keyed by
  `node.name`;
- a zone, and nodes in at least three zones; the node reads stock's `node.attr.zone`,
  which the operator passes with `-E` from the Pod's zone label;
- cluster settings read at start (`cluster.routing.allocation.awareness.attributes`,
  `serverless.copies.holder.enabled`, `serverless.wal.node_log.quorum.replica.enabled`,
  `serverless.wal.node_log.quorum.enabled`, `serverless.wal.node_log.quorum.replica.max_bytes`),
  then `serverless.storage.ebs.enabled`, which the node refuses until every live
  node serves the mode;
- `POST /_serverless/drain` before a node leaves for good: on a node that holds
  copies it evacuates them, and answers `drained: true` only once it has.

The node refuses `local_copy_dir` beside `page_cache_dir`, so in mode EBS the
local-copy disk replaces the page-cache tier.

## Decisions

Settled by two independent design reviews and a tie-break, as the project's
rules ask.

| Decision | Chosen | Why |
|---|---|---|
| API | `spec.storage {mode, localCopies {storageClassName, size, quorumLogSize, replaceLost}}`, per-pool `localCopies.size` | The node refuses an `ebs` index unless every live node serves the mode, so the mode is instance-wide; writers keep their own commits too, so pools may differ in size (both reviews). |
| Page cache | refused in mode EBS (CEL) and not rendered | the node refuses both directories (both reviews found it). |
| Identity | slot Pods named `<instance>-<role>-<zone hash>-<n>`, `node.name` = Pod name, a claim per slot | built on the slot work of the warm-cache volumes change. |
| Claim ownership | no owner reference; finalizer `serverless.opensearch.org/local-copies` | deleting the instance, or an older operator's claim collection, must never delete the only copies (both reviews). A recreated instance of the same name takes the claims back. |
| Zone pinning | require `volumeBindingMode: WaitForFirstConsumer`; the Pod's zone affinity stays required | portable across AWS EBS CSI and GCP PD CSI with no cloud code: the operator never reads a PV's topology key, which differs (`topology.ebs.csi.aws.com/zone`, `topology.gke.io/zone`). Regional PD is allowed and documented as double replication (tie-break: the Pod cannot follow a failover, so `node.attr.zone` stays true). |
| Rolls | in place, one Pod at a time across the whole instance, ingest first, lowest slot first; the slot comes back only after its old Pod object is gone; a roll waits for a green cluster | a surge moves a node's id to another disk, which orphans its holdings and forces a quorum-log takeover; rolling zones side by side can take both of a writer's peers (both reviews). |
| Stop | no `preStop` drain; `serverless.lifecycle.stop_drain_millis` 15000 | the preStop `POST /_serverless/drain` starts an evacuation on a holder, so every restart would shed copies; the node's own stop drain answers not ready without evacuating (both reviews found it). |
| Scale-in | evacuate the highest unwanted slot (Pod annotated `evacuation: requested`, then `drained`), one at a time, cluster green first; then remove the Pod and release its claim | a drain that cannot meet the copy rule never finishes by design, so it waits and reports. The annotation keeps a later pass from picking a second node and lets the operator ask again after a restart (the node does not persist a drain). |
| Escape hatch | `serverless.opensearch.org/abandon: "true"` on a leaving Pod | for a node that can never drain, such as one in a lost zone. Never automatic: a partition looks the same as a lost zone (both reviews). |
| Holder zones | the search pool needs Pods in at least `serverless.copies.min_zones` zones (at most the copies) and at least `serverless.copies.min` Pods (never fewer than 2: an evacuation asks every copy of search nodes); otherwise the spec is refused, except for a running pool already short that does not shrink | only search nodes hold copies (`holders_to_ask` keeps searching nodes); found on kind 2026-12-20: search in one zone refused zone-b writes and an evacuation waited until a second search zone came back. |
| Lost disk | `replaceLost` (default on) only when the claim is `Lost` or its PV is gone; the slot restarts on a new disk under the same name; one at a time | tie-break: a rebuilt volume gets a new quorum-log incarnation (ADR 0901 Q4), and the node's boot reconcile records the copies it lost in `relost.v2` and copies them back. A disk that fails to attach is never replaced: it may hold the only copies. For the same reason the page-cache release of a slot stranded on its disk's zone is skipped in mode EBS. |
| Unreachable nodes | not-ready/unreachable tolerations without a limit; `safe-to-evict: false`, `karpenter.sh/do-not-disrupt`; one instance-wide PDB `maxUnavailable: 1` | a new Pod cannot take the disk while the old one may hold it; autoscalers and node upgrades otherwise take one Pod a zone at once. |
| Disk budget | `local_copy_bytes = capacity × 95% − quorumLogSize − 1Gi`, from the claim's provisioned capacity, passed per Pod | the quorum journal shares the disk with its own cap (64Gi by default), which overflowed any disk under about 430Gi with a plain percentage (both reviews). `quorumLogSize` defaults to a quarter of the smallest disk, at most 64Gi. |
| Settings | the read-at-start keys first, then a roll in place, then `storage.ebs.enabled` once every Pod runs Ready at the new revision; a refused PUT shows on `ClusterSettingsApplied` | the node refuses `ebs.enabled` before every lease carries the mode; an image without the mode refuses the node keys at boot, which the Pod's crash reason shows. |
| Review fixes | `ebs.enabled` stays once persisted; only the instance-wide PDB (the eviction API refuses a Pod two budgets select); `minServing < replicas`; an outdated Pod unready past 10 minutes is restarted without the floor and health gates, but only while no other Pod is starting; a wanted slot is restarted while another node leaves; a wanted Pod marked for evacuation is rolled, and a drained node is asked again before its disk is released; a lost verdict is re-read before acting, a slot started again never mounts a lost disk, and disks are replaced one at a time while no other Pod is starting (Pods of other lost slots, Pods stuck past 10 minutes and Pods the scheduler has found no node for since 5 minutes do not count (shorter, it may be an autoscaler bringing a node up, so a replaced slot's new Pod still paces the next one), so two disks lost at once are replaced in turn and a cordoned zone does not hold a replacement for the full 10 minutes; a held replacement reports `WaitingToReplaceLostDisk` naming the Pod it waits on, both reviews of the kind run's finding); a claim is deleted (UID and version preconditions) before its finalizer goes; the derived quorum log cap is pinned in status; a separate `Evacuation` condition | from two code reviews of the first version and of the fixes. |
| Leaving node, one per zone | a leaving node is evacuated only once its zone serves its replicas without it; otherwise a slot starts first (`CreateBeforeLeaving`), as for the only node of a zone predating the mode | a drained node takes no new quorum log epochs (server PR 2120), so a zone with none holds the writes that need a peer there. Both reviews chose this over a server or docs-only change; the zone-count guard one review proposed is not added, since validation keeps three zones with replicas and every Pod is settled before an evacuation starts. Moving Pods that predate the mode now needs room for one extra Pod in the zone being moved; without it the new slot waits for a node (`WaitingForSchedule`) and the old Pod stays. A pre-mode Pod already evacuating when the operator is upgraded finishes its evacuation first, as before. |
| One-way | `mode` can go from S3 to EBS, never back (CEL) | an `ebs` index's only copies are on the disks. |
| Zones | at least three across the pools (checked by the operator) | copy placement and quorum peers need three (ADR 0901). |

## Checked against a node

Provisional, local processes on the fs store, node built from `feature/ebs-mode`
at 2d5bb5b4, config rendered by this operator code: four nodes (ingest zone a,
search zones b, c, c) booted; the first settings PUT and the in-place roll worked;
`ebs.enabled` was accepted; an `ebs` index took 20 documents and every search node
counted 20 with copies on all four disks; a search node restarted with the same
name and disk kept its copies and the count; `POST /_serverless/drain` on two
holders reached `drained: true`, the second through the operator's own client.
Both holders reported `held: 0`, so no shard moved: the move itself is covered by
the node's tests, not by this check. What it found:

- the zone env above (without it a bulk fails with "too few holders confirmed");
- a holder answers its drain status with `phase` and a `waiting` map, not `state`;
  the client reads both shapes (`ebs_node_test.go` holds the real bodies);
- an `ebs` index create is refused ("has not read the members yet") for about a
  minute after the nodes start; the guide says to retry.

## Not built

- The state role (`serverless.state.*`), whose platform membership expects
  `<prefix><ordinal>` names; a later slice adds a `state` pool.
- A check that `relost.waiting` reached 0 after a disk is replaced.
- Volume attach limits surfaced in status (the scheduler honours them; a Pod
  then stays Pending with the scheduler's reason).
