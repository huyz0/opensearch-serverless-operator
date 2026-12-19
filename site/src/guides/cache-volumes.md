# Keep page caches across restarts

A search Pod's page cache holds the segment bytes it read from the bucket. On the default `emptyDir` it is lost whenever the Pod is replaced, so a rollout or a rescheduled Pod starts cold and fetches its working set again. On Kubernetes nodes without local NVMe, give each Pod slot its own network disk instead: a replaced Pod reattaches the same disk under the same node name and serves its first searches from it.

Nodes stay cattle. The bucket holds every byte; the disk is only a cache, and losing one costs warmth, never data.

## Choose a volume type

`pageCache.volume.type` on a pool says where its tier lives:

| Type | What each Pod gets | Survives a Pod replacement | Use it for |
|---|---|---|---|
| `EmptyDir` (default) | The node's ephemeral storage, `sizeLimit` = `pageCache.size` + 1Gi | no | nodes with local NVMe as ephemeral storage |
| `Ephemeral` | A generic ephemeral volume from `storageClassName`, made and deleted with the Pod | no | a local NVMe class (TopoLVM, OpenEBS LVM, a local static provisioner) |
| `Persistent` | One `ReadWriteOncePod` claim per role, zone and slot, kept across Pods | yes, after a clean stop | network disks: EBS, Persistent Disk, Hyperdisk, Azure Disk |

```yaml
search:
  zones: [{name: us-east-1a, replicas: 3, minServing: 2}]
  resources: {requests: {cpu: "2", memory: 8Gi}}
  pageCache:
    size: 50Gi
    volume: {type: Persistent, storageClassName: oss-cache}
```

Every claimed volume needs a StorageClass with `volumeBindingMode: WaitForFirstConsumer`, so each disk is made in the zone its Pod is scheduled in. The operator reads the class before it creates a Pod and stalls the instance with `StorageClassNotZonal` if the class binds `Immediate`, does not exist, or no class is named and the cluster has no default. Without the optional StorageClass read permission it skips the check.

## How slots work

With `Persistent`, the pool's Pods in a zone run in numbered slots. Slot `n` has a Pod named `<instance>-<role>-<8 hex>-<n>` and a claim named `<pod name>-cache`, so the node in a slot always has the same node id, and with it the same shards. The node gets `serverless.node.page_cache_keep: "true"`: when it stops cleanly it saves its tier's index next to the cache, and the next node in the slot loads it, checks every page against its checksum on first read, and starts warm. A crash or kill saves nothing, and the next start is cold.

- **Restart and rollout.** A rollout surges one new Pod into the lowest free slot, then retires the oldest outdated Pod; the next surge takes the slot just freed, with its warm disk. So slots `0` to `replicas` exist: the extra one is the spare the first surge of each rollout uses, and its disk is kept too.
- **A terminating or lost Pod keeps its slot** until its object is gone, because its process may still run and its disk may still be attached. A replacement made meanwhile takes another slot.
- **Scale-down** removes the Pod in the highest slot. Claims of slots past `replicas`, of zones or roles removed from the spec, and of a pool switched away from `Persistent` are deleted once no Pod mounts them. A zone scaled to zero keeps no disk.
- **A disk bound to a node that is gone.** If a slot's Pod cannot schedule for two minutes because its volume is bound to a node it cannot run on, the operator deletes the slot's claims and Pod and makes them again, cold. This is for local disks; network disks follow their zone, not a node.
- **Growing.** Raise `pageCache.size` and the claims are grown before each slot's next Pod starts, which waits until the disk itself has grown (the file system grows when the Pod mounts it). The class needs `allowVolumeExpansion: true`; otherwise the instance stalls with `VolumeExpansionFailed`. A `Persistent` cache cannot shrink and keeps its `storageClassName`: to change either, switch the pool to `EmptyDir`, let the roll finish, then switch back.
- Each disk is `pageCache.size` plus a tenth plus 1Gi, rounded up to whole Gi, for the file system's reserve and the tier's index.

Keep instance names to 45 characters or fewer, so slot Pod names fit a 63-character host name.

## AWS: EBS

Install the [EBS CSI driver](https://github.com/kubernetes-sigs/aws-ebs-csi-driver) (an EKS add-on). gp3 is the usual choice: its baseline of 3,000 IOPS and 125 MiB/s is enough for a cache, and both can be raised without moving data.

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: oss-cache}
provisioner: ebs.csi.aws.com
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
reclaimPolicy: Delete
parameters:
  type: gp3
  encrypted: "true"
```

- An EBS volume can be modified once every six hours, so grow `pageCache.size` in steps you mean to keep.
- Each instance type has a limit on attached volumes, shared with network interfaces on many types. Count one cache disk per search Pod against it when you pack Pods onto nodes.
- A reattach takes seconds after a clean stop. After a node dies, Kubernetes force-detaches the volume about six minutes later, so that slot's Pod waits that long; the other Pods keep serving.

## Google Cloud: Persistent Disk and Hyperdisk

Use the Compute Engine PD CSI driver, built into GKE. GKE's own `standard-rwo` (pd-balanced) and `premium-rwo` (pd-ssd) classes already bind `WaitForFirstConsumer`, so you can name one of them directly. Newer machine series (C3, C4, N4 and others) attach only Hyperdisk; use a Hyperdisk class there.

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: oss-cache}
provisioner: pd.csi.storage.gke.io
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
reclaimPolicy: Delete
parameters:
  type: pd-balanced          # or hyperdisk-balanced on Hyperdisk-only machine series
```

- A pd-balanced disk is at least 10Gi; smaller requests are rounded up and billed at that size.
- Disks are encrypted at rest by default; add `disk-encryption-kms-key` to the parameters for a customer-managed key.
- Attach limits depend on the machine type; count one cache disk per search Pod.

## Azure: managed disks

The Azure Disk CSI driver's built-in `managed-csi` class (StandardSSD_LRS) binds `WaitForFirstConsumer` and allows expansion; `managed-csi-premium` uses Premium SSD. Name either in `storageClassName`.

## Requirements and caveats

- `ReadWriteOncePod` needs Kubernetes 1.29 or later (beta from 1.27) and a CSI driver that supports it; the EBS, PD and Azure Disk drivers do. Without it the claim stays `Pending`; the claim's events say why.
- The cache holds copies of recently read data, including data of deleted indices until it is evicted. Use an encrypted class if the bucket's data is sensitive, as the examples do.
- The operator needs `persistentvolumeclaims` in its namespace and, for the class check, `get` and `list` on `storageclasses` through a ClusterRole; see [Operator flags and permissions](../reference/operator.md).

Back to [Configure an instance](../configure.md).
