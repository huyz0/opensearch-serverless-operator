# Operator flags and permissions

The operator is one binary, `cmd/oss-operator`, run as a single-replica Deployment with leader election. It watches one namespace and needs no cluster-wide access beyond its CRD and an optional read of StorageClasses.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--watch-namespace` | `$WATCH_NAMESPACE` | Namespace of the managed instances and the leader election lease. Required. |
| `--leader-elect` | `true` | Use leader election. |
| `--workers` | `4` | Instances reconciled at once, so one slow settings PUT (up to 10 s) does not hold the others. |
| `--health-probe-bind-address` | `:8081` | Serves `/healthz` and `/readyz`. |
| `--metrics-bind-address` | `0` (off) | Controller metrics listen address. |
| `--operator-namespace` | `$POD_NAMESPACE` | The operator's own namespace. An instance in another namespace selects the operator there in its NetworkPolicy. |
| `--operator-pod-labels` | `app.kubernetes.io/name=oss-operator` | Labels of the operator's own Pods, `k=v[,k=v]`. An instance's NetworkPolicy admits them to 9200 for the settings PUT; change it if you relabel the Deployment. |

## Deployment

[`config/rust/deployment.yaml`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/rust/deployment.yaml) runs it as UID 65532, non-root, read-only root filesystem, all capabilities dropped, requesting 50m CPU and 64Mi with a 256Mi limit. Set its image to a digest built from the repository `Dockerfile`.

## Permissions

A namespaced Role in [`config/rust/rbac.yaml`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/rust/rbac.yaml):

| Resources | Verbs | Why |
|---|---|---|
| `opensearchserverlesses` | get, list, watch | the instances |
| `opensearchserverlesses/status` | get, update, patch | the status |
| `opensearchserverlesses/finalizers` | update | owner references |
| `pods` | get, list, watch, create, patch, delete | node Pods; patch records an evacuation in storage mode EBS |
| `configmaps`, `services`, `poddisruptionbudgets` | get, list, watch, create, update, delete | rendered objects |
| `networkpolicies` | get, list, watch, create, update, delete | the policy `spec.networkPolicy` asks for |
| `serviceaccounts` | get, create | node identity for Kubernetes membership |
| `roles` | get, create, update | the node's EndpointSlice access |
| `rolebindings` | get, create, update, delete | the same; deleted and recreated if its `roleRef` changed |
| `endpointslices` | get, list, watch | granted on to the node's Role |
| `persistentvolumeclaims` | get, list, watch, create, patch, delete | the claims of a `Persistent` page cache: made per slot, grown, deleted when unheld and surplus |
| `secrets` | get | the pinned Secrets, read directly |
| `persistentvolumes` (ClusterRole) | get | storage mode EBS: whether a slot's disk is gone. Optional; without it only a `Lost` claim counts |
| `events` | create, patch | events |
| `leases` | get, create, update | leader election |

It never lists Secrets, and it caches Pods, ConfigMaps, Services, disruption budgets, NetworkPolicies and PersistentVolumeClaims only when they carry an instance's UID label.

A ClusterRole and ClusterRoleBinding, `oss-operator-storageclasses-oss-system`, grant `get` and `list` on `storageclasses`, read directly before a Pod with a claimed page cache volume is made, to refuse a class that binds `Immediate` ([Keep page caches across restarts](../guides/cache-volumes.md)). They are optional: without them the check is skipped. Their names are cluster-wide, so an operator installed in another namespace renames both and sets the binding subject's namespace.

Back to the [Reference](../reference.md).
