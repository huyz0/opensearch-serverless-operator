# Status and conditions

The instance's status says what the operator is doing and why it is waiting, so you rarely need to read Pods or logs first. `kubectl get oss` shows `Ready` and its reason; `-o yaml` shows every condition, the revision, and ready and updated counts per pool and zone.

## Conditions

| Condition | True means | Reasons |
|---|---|---|
| `Ready` | every role and zone has its replicas ready at the current revision | `Ready`; when false: `Progressing`, `InvalidSpec`, `CredentialsUnavailable` |
| `Progressing` | a rollout, scale or repair is under way | the step, below; `Complete` when false |
| `Degraded` | some zone has fewer ready Pods than `minServing` | `BelowFloor`; `AtOrAboveFloor` when false |
| `ClusterSettingsApplied` | `clusterSettings` are persisted | `Applied`, `NothingToApply`; when false: `WaitingForIngest`, `NoIngestPool`, `ApplyFailed` |

`Ready` reflects the Pods only. A failing settings PUT shows in `ClusterSettingsApplied` and is retried every 30 s, while the Pods keep serving.

## Progressing reasons

The reason is the action and its cause, and the message names the role, zone and Pod:

| Reason | Meaning |
|---|---|
| `CreateBelowReplicas` | a zone has fewer Pods than `replicas`; creating one |
| `CreateRolloutSurge` | creating a new-revision Pod before retiring an old one |
| `WaitWaitingForPodToSettle` | the surge Pod is not yet Ready for `minReadySeconds` |
| `DeleteRolloutRetire` | retiring an old-revision Pod; its drain starts |
| `WaitWaitingForDrain` | a removed Pod is still draining |
| `WaitWaitingForFloor` | removing a Pod would take the zone below `minServing` |
| `DeleteRetireUnserving` | removing an old-revision Pod that is not serving anyway |
| `DeleteScaleDown` | removing the newest surplus Pod |
| `DeleteRemoveFinished` | removing a Pod that finished or failed |
| `WaitingForPods` | every Pod exists; waiting for them to be ready |

## When a Pod cannot start

If a Pod at the current revision cannot start or keeps failing, `Progressing` and `Ready` add why:

- it cannot be scheduled, with the scheduler's message (for example, its zone has no node left);
- its image cannot be pulled, or a Secret or key it needs is missing (`ImagePullBackOff`, `ErrImagePull`, `CreateContainerConfigError` and similar);
- it is crash-looping, with its restart count and exit code. If the last log line is one of the node's own `opensearch-serverless node:` refusals, it is quoted, cut to 300 bytes; for `OOMKilled` and similar the reason is given instead.

A typical refusal is an edge whose buffers do not fit the memory pool; see [Listeners](edge.md#memory).

## Spec and credential errors

- `InvalidSpec`: something the API server could not check, such as an unknown `serverless.node.*` key or a bad plugin policy. The message says which. See [Node and cluster settings](settings.md).
- `CredentialsUnavailable`: a pinned Secret is missing, is not immutable, lacks a key, or the admin password does not match its hash. The operator checks again every minute. See [Security](security.md).

Back to [Operations](../operations.md).
