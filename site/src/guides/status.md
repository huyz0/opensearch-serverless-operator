# Status and conditions

The instance's status says what the operator is doing and why it is waiting, so you rarely need to read Pods or logs first. `kubectl get oss` shows `Ready`, the step the operator is on (the `Progressing` reason, `Complete` once settled), and each pool's ready Pods out of its desired count (`Ingest 1/1`, `Search 2/3`); `kubectl describe oss` adds the instance's events; `-o yaml` shows every condition, the revision, and ready and updated counts per pool and zone.

## Conditions

| Condition | True means | Reasons |
|---|---|---|
| `Ready` | every role and zone has its replicas ready at the current revision | `Ready`; when false: `Progressing`, `InvalidSpec`, `CredentialsUnavailable`, `PrefixInUse` |
| `Progressing` | a rollout, scale or repair is under way | the step, below; when false: `Complete`, `InvalidSpec`, `CredentialsUnavailable`, `PrefixInUse` |
| `Degraded` | some zone has fewer ready Pods than `minServing` | `BelowFloor`; `AtOrAboveFloor` when false |
| `ClusterSettingsApplied` | `clusterSettings` are persisted | `Applied`, `NothingToApply`; when false: `WaitingForIngest`, `NoIngestPool`, `ApplyFailed` |

| `StorageReady` | in storage mode EBS, `ebs` indices may be created; it stays True through rolls and unready Pods | `Enabled`; when false: `PersistingSettings`, `RollingOntoEBS` |
| `Evacuation` | in storage mode EBS, a node leaving for good is copying what it holds to the others | `Evacuating` (the message names what it waits on), `EvacuationBlocked` (the node cannot be asked); `Idle` when false |

`Ready` reflects the Pods only. A failing settings PUT shows in `ClusterSettingsApplied` and is retried every 30 s, while the Pods keep serving.

## Progressing reasons

The reason is the action and its cause (a wait names only its cause), and the message names the role, zone and Pod:

| Reason | Meaning |
|---|---|
| `CreateBelowReplicas` | a zone has fewer Pods than `replicas`; creating one |
| `CreateBeforeLeaving` | EBS mode: a slot starts before a leaving node is evacuated, because its zone would otherwise serve fewer than `replicas` (a drained node takes no new quorum log epochs) |
| `CreateRolloutSurge` | creating a new-revision Pod before retiring an old one |
| `WaitingForPodToSettle` | the surge Pod is not yet Ready for `minReadySeconds` |
| `WaitingToReplaceLostDisk` | EBS mode: a slot's disk is lost and its replacement waits for the named Pod to finish starting (one disruption at a time) |
| `DeleteRolloutRetire` | retiring an old-revision Pod; its drain starts |
| `WaitingForDrain` | a removed Pod is still draining |
| `WaitingForFloor` | removing a Pod would take the zone below `minServing` |
| `DeleteRetireUnserving` | removing an old-revision Pod that is not serving anyway |
| `DeleteScaleDown` | removing a surplus Pod: the newest, or with a `Persistent` page cache the one in the highest slot |
| `DeleteRemoveFinished` | removing a Pod that finished or failed |
| `WaitingForPods` | every Pod exists; waiting for them to be ready |
| `WaitingForVolumeExpansion` | a slot's claim was grown for a larger `pageCache.size`; its next Pod starts once the disk has grown |
| `DeleteRolloutInPlace` | storage mode EBS: stopping a Pod to start its slot again at the new revision |
| `EvacuateLeavingNode` | storage mode EBS: a leaving node is copying what it holds to the others |
| `DeleteScaleDownEvacuated`, `DeleteScaleDownAbandoned` | storage mode EBS: removing a leaving node that evacuated, or that was annotated `abandon` |
| `ReplaceDiskLost` | storage mode EBS: a slot's disk is lost; its Pod and claim go, and it starts on a new disk |
| `WaitingForHealth` | storage mode EBS: the cluster is not green, so no node is taken away |
| `DeleteRolloutNotReady` | storage mode EBS: restarting an outdated Pod unready for 10 minutes, which serves nothing, so a fixed spec can replace a broken one |
| `WaitingForSchedule` | storage mode EBS: a Pod cannot be scheduled, as in a lost zone |

## When a Pod cannot start

If a Pod at the current revision cannot start or keeps failing, `Progressing` and `Ready` add why:

- it cannot be scheduled, with the scheduler's message (for example, its zone has no node left);
- its image cannot be pulled, or a Secret or key it needs is missing (`ImagePullBackOff`, `ErrImagePull`, `CreateContainerConfigError` and similar);
- it is crash-looping, with its restart count and exit code. If the last log line is one of the node's own `opensearch-serverless node:` refusals, it is quoted, cut to 300 bytes; for `OOMKilled` and similar the reason is given instead.

A typical refusal is an edge whose buffers do not fit the memory pool; see [Listeners](edge.md#memory).

## Events

The operator records an event on the instance for each Pod it creates or deletes (`CreatedPod`, `DeletedPod`, with the role, zone and cause), for each page cache claim it deletes (`DeletedVolume`) or makes again because its Pod could not schedule on the disk's node (`ReleasedStrandedVolume`, a warning), and when a condition reaches a state worth knowing: `Ready`, `InvalidSpec`, `CredentialsUnavailable` and `PrefixInUse` for `Ready`; `BelowFloor` for `Degraded`, when a zone that had been at its floor drops below it (a new instance or zone starts below its floor while it boots, which is not news); `Applied` and `ApplyFailed` for cluster settings. Problems are `Warning` events. An event is recorded only when the reason changes, so a settled instance, or one retrying the same failure, records nothing more.

```bash
kubectl -n oss-system describe oss demo
kubectl -n oss-system get events --field-selector involvedObject.name=demo
```

## Spec and credential errors

- `InvalidSpec`: something the API server could not check, such as an unknown `serverless.node.*` key, a bad plugin policy or NetworkPolicy peer, or a `store.s3.prefix` other than the one the instance already uses. `Progressing` turns false with the same reason, since nothing moves until the spec is fixed; the pool counts are those of the last pass that could plan. The message says which. See [Node and cluster settings](settings.md).
- `PrefixInUse`: another instance of the namespace already runs on the same bucket and an overlapping prefix, or the prefix this instance adopts may still be written by Pods of a deleted instance that are stopping. Nothing is created; it is checked again every 30 s, so the instance starts once the other or its Pods are gone. See [Protect the data](data-safety.md#bring-a-deleted-instance-back).
- `StorageClassNotZonal`: a pool's `pageCache.volume` names a StorageClass that does not exist or binds `Immediate`, or names none and the cluster has no default class. No Pod of that pool is created; checked again every minute. See [Keep page caches across restarts](cache-volumes.md).
- `VolumeExpansionFailed`: a slot's claim could not be grown to a larger `pageCache.size`, usually because its class does not allow volume expansion. Its next Pod is not created; checked again every minute.
- `CredentialsUnavailable`: a pinned Secret is missing, is not immutable, lacks a key, or the admin password does not match its hash. The operator checks again every minute. See [Security](security.md).

Back to [Operations](../operations.md).
