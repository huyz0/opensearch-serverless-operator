# Operator flags and permissions

The operator is one binary, `cmd/oss-operator`, run as a single-replica Deployment with leader election. It watches one namespace and needs no cluster-wide access beyond its CRD.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--watch-namespace` | `$WATCH_NAMESPACE` | Namespace of the managed instances and the leader election lease. Required. |
| `--leader-elect` | `true` | Use leader election. |
| `--workers` | `4` | Instances reconciled at once, so one slow settings PUT (up to 10 s) does not hold the others. |
| `--health-probe-bind-address` | `:8081` | Serves `/healthz` and `/readyz`. |
| `--metrics-bind-address` | `0` (off) | Controller metrics listen address. |

## Deployment

[`config/rust/deployment.yaml`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/rust/deployment.yaml) runs it as UID 65532, non-root, read-only root filesystem, all capabilities dropped, requesting 50m CPU and 64Mi with a 256Mi limit. Set its image to a digest built from the repository `Dockerfile`.

## Permissions

A namespaced Role in [`config/rust/rbac.yaml`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/rust/rbac.yaml):

| Resources | Verbs | Why |
|---|---|---|
| `opensearchserverlesses` | get, list, watch | the instances |
| `opensearchserverlesses/status` | get, update, patch | the status |
| `opensearchserverlesses/finalizers` | update | owner references |
| `pods` | get, list, watch, create, delete | node Pods |
| `configmaps`, `services`, `poddisruptionbudgets` | get, list, watch, create, update, delete | rendered objects |
| `serviceaccounts` | get, create | node identity for Kubernetes membership |
| `roles` | get, create, update | the node's EndpointSlice access |
| `rolebindings` | get, create, update, delete | the same; deleted and recreated if its `roleRef` changed |
| `endpointslices` | get, list, watch | granted on to the node's Role |
| `secrets` | get | the pinned Secrets, read directly |
| `events` | create, patch | events |
| `leases` | get, create, update | leader election |

It never lists Secrets, and it caches only objects carrying an instance's UID label.

Back to the [Reference](../reference.md).
