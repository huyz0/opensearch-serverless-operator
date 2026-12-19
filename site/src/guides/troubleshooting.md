# Troubleshooting

Start from what you see. Each section names a symptom, how to find the cause, and the fix. In almost every case the first command is `kubectl -n oss-system get oss`, whose `Step` column is the `Progressing` reason, followed by `kubectl -n oss-system describe oss <name>` for the condition messages and events.

## A rollout does not move

| `Step` | Cause | Fix |
|---|---|---|
| `WaitingForPodToSettle` for minutes | the surge Pod is not Ready: still booting, crashing, or failing its readiness probe | read the `Ready` message; it quotes a crash or a scheduling failure. `kubectl logs <pod>` for the rest |
| `WaitingForFloor` | removing a Pod would take the zone below `minServing`, usually because another Pod of the zone is not Ready | fix the unready Pod; or the zone runs at `replicas == minServing` and a surge Pod cannot be scheduled. Add room on the zone's nodes |
| `WaitingForDrain` | a removed Pod is still draining | normal for up to the termination grace (120 s). A Pod stuck `Terminating` on a lost Kubernetes node stops holding the roll a minute past its deadline |
| `WaitingForPods` | every Pod exists; some are not Ready yet | read the Pods' events and the status message |
| `InvalidSpec` | the spec has something the API server could not check | the message names it; fix the spec. A `store.s3.prefix` other than the one in use: remove it |
| `PrefixInUse` | another instance of the namespace runs on the same bucket and prefix, or a deleted instance's Pods are still stopping | delete the other instance, or wait for its Pods; it is checked every 30 s |
| `CredentialsUnavailable` | a pinned Secret is missing, not immutable, missing a key, or the admin password does not match its hash | recreate the Secret under a new name and point the spec at it |

## Pods crash-loop

The `Ready` message carries the restart count, the exit code and, when the node refused to start, its own `opensearch-serverless node:` line. Common ones:

- **The edge does not fit in memory**: raise the pool's memory request to about 2Gi, or lower `serverless.node.edge_max_streams` ([Listeners](edge.md#memory)).
- **`OOMKilled`**: the container limit is below what the node used. Set the limit equal to the request; the node budgets 75% of the request.
- **A setting the node refuses at boot** whose key passed the checks: the API server refuses cluster and index keys in `nodeSettings`, and the operator reports unknown `serverless.node.*` keys as `InvalidSpec`, so this is a key outside `serverless.*` or a value the node cannot parse. The quoted line names it.
- **`membership: kubernetes` on an image without the feature**: see [Kubernetes membership](membership.md#recovery).
- **A plugin library refused**: its `sha256` in `pluginPolicy` does not match the file.

## Pods never become Ready

- **Probes get 401, then 429.** With `security`, the probe helper uses the password from the admin Secret. If that Secret was deleted and recreated under the same name, the kubelet can still hand Pods the old data. Create a new Secret under a new name and point `adminSecretRef` at it ([Security](security.md#rotate-the-admin-password)).
- **Every Pod answers 503.** The node cannot reach the bucket: a wrong endpoint, a wrong region, a key without access, or a network policy blocking egress. The node log says which request failed. Liveness passes on a 503, so the Pods stay up and recover when the bucket is reachable.
- **New Pods fail their startup probe after an operator upgrade.** The node image's `oss-rust-drain` helper predates the operator. Upgrade the node image first ([Upgrade, scale, rotate and delete](day-two.md#upgrade-the-operator-and-the-node-together)).

## A Pod stays Pending

The scheduler cannot place it. Check that some Kubernetes node carries exactly the zone's `topology.kubernetes.io/zone` value, matches the pool's `nodeSelector`, tolerates its taints, and has the CPU, memory and ephemeral storage (`pageCache.size` plus 1Gi) free. A zone with no schedulable node stands aside; the other zones still roll.

With a `pageCache.volume` of `Ephemeral` or `Persistent`, also check the Pod's claim: `kubectl get pvc` and its events. A claim stays `Pending` when its class cannot provision `ReadWriteOncePod` or the zone has no capacity; a network disk still attached to a node that died is force-detached after about six minutes; a `Persistent` slot whose disk is bound to a node that is gone gets a new disk after two minutes ([Keep page caches across restarts](cache-volumes.md)).

## Writes or searches fail

| Answer | Look at |
|---|---|
| `503 unavailable_shards_exception` on writes | is any ingest Pod Ready? (`Ingest` column) |
| `429` | the node is protecting a memory pool or a queue; see the pool metrics in [Monitoring](monitoring.md) and add Pods or memory |
| a search misses a write just made | visibility takes about a refresh interval; pass `refresh=true`, and send searches to the search Service ([Connect clients](clients.md)) |
| `401` or `403` | the client's credentials or roles under the security plugin |
| 400 naming something "not supported" | a stock feature the node refuses by design or has not ported; see the node's [compatibility notes](https://github.com/huyz0/opensearch-serverless/blob/main/docs/compatibility.md) |

## Cluster settings are not applied

`ClusterSettingsApplied=False`:

- `WaitingForIngest`: no ingest Pod is Ready yet; it applies once one is.
- `NoIngestPool`: the instance has no ingest pool, so nothing can take the PUT.
- `ApplyFailed`: the PUT failed. The message has the node's answer: usually a value of the wrong type for a known key, or an authentication or network failure. It is retried every 30 s. (Object values and `serverless.membership.*` keys never get this far; they are `InvalidSpec`.)

A setting changed through `_cluster/settings` by hand stays until `clusterSettings` change again; the operator does not poll.

## Collect for a bug report

```bash
kubectl -n oss-system get oss <name> -o yaml
kubectl -n oss-system describe oss <name>
kubectl -n oss-system get pods -l serverless.opensearch.org/instance=<name> -o wide
kubectl -n oss-system logs deploy/oss-operator --tail=500
kubectl -n oss-system logs <failing pod> --previous
```

Never paste the Secrets. Open an issue on [GitHub](https://github.com/huyz0/opensearch-serverless-operator/issues).

Back to [Operations](../operations.md).
