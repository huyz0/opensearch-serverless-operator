# Storage mode EBS

In storage mode EBS every node keeps a disk of its own, kept across restarts and rolls under the same node name, so the instance can serve `ebs` indices: indices whose acknowledged writes and segments live on node disks, copied across zones, instead of in the bucket. Hybrid indices, whose bucket keeps every write, stay the default and are still served. The mode needs a node image built from opensearch-serverless `main` (EBS mode merged there on 2026-12-20), nodes in at least three zones, search Pods in at least two of them (only search nodes hold copies of other nodes' commits, and a commit needs `serverless.copies.min` copies, 2 by default, in `serverless.copies.min_zones` zones, never fewer than 2, and an evacuation asks all of them of search nodes, so the operator refuses a spec with fewer search Pods or zones than that; it is a floor, not headroom: at exactly the floor a search roll or a lost zone stalls writes, and an index's own `index.serverless.copies.min` can ask for more), and a StorageClass that makes each disk in its Pod's zone. How the node side works, what each setting does and what is not built yet are on the server's doc site: [EBS mode at a glance](https://huyz0.github.io/opensearch-serverless/site/ebs/index.html), [design](https://huyz0.github.io/opensearch-serverless/site/ebs/design.html), [settings](https://huyz0.github.io/opensearch-serverless/site/ebs/settings.html) and [failures and limits](https://huyz0.github.io/opensearch-serverless/site/ebs/failures.html).

## Turn it on

```yaml
spec:
  storage:
    mode: EBS
    localCopies:
      storageClassName: local-copies   # WaitForFirstConsumer, see below
      size: 500Gi                      # each node's disk
      # quorumLogSize: 64Gi            # default: a quarter of the smallest disk, at most 64Gi
      # replaceLost: true              # default
  ingest:
    zones: [{name: us-east-1a, replicas: 2}, {name: us-east-1b, replicas: 2}, {name: us-east-1c, replicas: 2}]
  search:
    localCopies: {size: 1Ti}           # a pool may set its own size
    zones: [{name: us-east-1a, replicas: 2}, {name: us-east-1b, replicas: 2}, {name: us-east-1c, replicas: 2}]
```

What happens:

1. Each Pod runs in a slot named `<instance>-<role>-<zone hash>-<n>`, which is also its `node.name`, with a PersistentVolumeClaim `<slot>-local-copies` mounted at `/var/lib/serverless/local-copies`.
2. Once an ingest Pod is ready, the operator persists the mode's cluster settings (the `zone` awareness attribute, holder copies, the quorum log and its replica's size, a 15 s stop drain and a 5 minute `node_left` grace) and the Pods roll once, in place, onto them.
3. When every Pod runs Ready at the new revision, it persists `serverless.storage.ebs.enabled: true`, and the `StorageReady` condition turns True. Create an `ebs` index then with `index.serverless.storage.mode: ebs`; for about a minute after the nodes start, the create may be refused with "has not read the members yet", so retry it ([Run EBS mode](https://huyz0.github.io/opensearch-serverless/site/ebs/guide.html)).

The mode can change from S3 to EBS on a running instance, never back: an `ebs` index's only copies are on the disks. `storageClassName` and `quorumLogSize` cannot change; `size` can grow where the class allows expansion. `pageCache` is refused in mode EBS: the node refuses a page cache beside local copies, and the local-copy disk serves reads instead.

## StorageClasses

Any CSI driver works if its class binds `WaitForFirstConsumer`, so each disk is made in the zone its Pod is pinned to; the operator refuses an `Immediate` class. Use `reclaimPolicy: Retain`, so a claim deleted by mistake leaves its disk to bind again.

The page-cache classes in [Keep page caches across restarts](cache-volumes.md) use `Delete`, since a cache can be lost; here the disk holds data, so keep `Retain`. That page also has Hyperdisk and Azure examples.

AWS (EBS CSI driver):

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: local-copies}
provisioner: ebs.csi.aws.com
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Retain
allowVolumeExpansion: true
parameters: {type: gp3, throughput: "250", iops: "6000", encrypted: "true"}
```

GCP (Persistent Disk CSI driver):

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: local-copies}
provisioner: pd.csi.storage.gke.io
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Retain
allowVolumeExpansion: true
parameters: {type: pd-balanced}       # hyperdisk-balanced on C3, C4, N4 machines
```

Match the disk type to the machine series: some GCP series take only Hyperdisk, others cannot take it. A regional persistent disk (`replication-type: regional-pd`) works but pays for replication the node already does across zones, and the Pod cannot follow a failover into the other zone: its slot stays pinned to its own. Each disk counts against the node's volume attach limit (about 28 on many AWS Nitro types, shared with network interfaces); a Pod past it stays Pending with the scheduler's reason.

## Rolls, restarts and scale

- **Rolls** go in place, one Pod at a time across the whole instance, writers first: the slot's Pod stops, and only once its object is gone does the slot start again, with the same name and disk. A roll waits for the cluster to be green before each Pod, and for each restarted Pod to settle; an outdated Pod unready for 10 minutes serves nothing and is restarted while no other Pod is starting, so fixing a bad spec rolls a crashing Pod. Each zone's `minServing` must be below its `replicas`. Once set, `serverless.storage.ebs.enabled` stays through rolls and unready Pods. Disruptions by others (node drains, upgrades, autoscalers) go through one instance-wide PodDisruptionBudget with `maxUnavailable: 1`.
- **A restart** keeps everything the disk holds. The Pods have no `preStop` drain, which on a node holding copies would start an evacuation; the node's own stop drain answers not ready for 15 s before it retires.
- **Scaling in** removes the highest slot. The operator first asks that node to evacuate (`POST /_serverless/drain`) and marks the Pod `serverless.opensearch.org/evacuation: requested`; the node copies what it holds to the others, which can take hours, and the `Evacuation` condition says `Evacuating`. Before the Pod goes, the node is asked once more: one that restarted since it drained has forgotten the drain, and is evacuated again. Once the node answers drained, the Pod is removed and its claim released (`serverless.opensearch.org/released: drained`) and deleted. One node evacuates at a time, only while the cluster is green.
- **Scaling back up** while a node evacuates keeps that slot: the node is restarted in place, which ends its drain.
- **Scaling out** adds slots; the new nodes fill through the node's own placement.
- **Deleting the instance** leaves the claims: they have no owner, and a finalizer holds them. Recreate the instance under the same name (and `store.s3.prefix`) to take them back, or delete them by hand once the data is not needed: remove the `serverless.opensearch.org/local-copies` finalizer, then delete the claim.

## Failures

| What fails | What happens | What you do |
|---|---|---|
| A node's Pod crashes | it restarts in place with its disk | nothing |
| A Kubernetes node stops answering | its Pods stay bound to it (no eviction timeout): a new Pod could not take the disk while the old one may hold it. The cluster turns yellow; the nodes' repair copies what is short after the `node_left` grace | if the node is gone for good, taint it `node.kubernetes.io/out-of-service=nodeshutdown:NoExecute` so its Pods and disks are released; the slot then restarts elsewhere in the zone |
| A zone is lost | its slots stay Pending; rolls and scale-in wait for a green cluster | to drop the zone, set its `replicas` to 0 and annotate its Pods `serverless.opensearch.org/abandon: "true"`: they go without evacuating, and their claims are released |
| A disk is lost (claim `Lost`, or its PersistentVolume deleted) | with `replaceLost`, the operator releases the claim, removes the Pod and starts the slot on a new disk under the same name; the node copies back what the disk held. One slot at a time | nothing; `replaceLost: false` leaves it to you |
| A disk fails to attach | waited for: the disk may hold the only copies | fix the attachment, or delete the PersistentVolume if the disk is gone |
| A node that drained stops answering before its Pod is removed | the operator asks every node once more before releasing its disk, since a restarted node forgets its drain; one that cannot answer shows `EvacuationBlocked` | if the node is gone for good, annotate its Pod `serverless.opensearch.org/abandon: "true"` |
| An evacuation cannot finish | it waits; the `Evacuation` condition shows the node's `waiting` reasons (often too few nodes or zones left for the copy rule) | add capacity, or abandon the Pod |

## Upgrades

Upgrade the node image before turning the mode on, and never downgrade it below the mode: an older node discards the newer pin logs on its disk. The operator needs `patch` on Pods and `get` on PersistentVolumes beyond the S3 mode's permissions ([Operator flags and permissions](../reference/operator.md)).

The decisions behind each rule are in the [design record](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/ebs-mode.md).

[Back to the overview](../introduction.md)
