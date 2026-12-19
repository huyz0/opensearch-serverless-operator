# Store and credentials

An instance stores everything in one existing S3-compatible bucket. The operator never creates, empties or deletes the bucket; it only points the nodes at it. Every node of the instance uses the prefix `<instance-uid>/`, so several instances can share a bucket without sharing state.

```yaml
spec:
  store:
    s3:
      bucket: oss-prod
      region: us-east-1
      endpoint: https://s3.us-east-1.amazonaws.com
      credentialsSecretRef: {name: s3}
```

| Field | Notes |
|---|---|
| `bucket` | An existing bucket. Cannot change once set. |
| `region` | Used to sign requests. Cannot change once set. |
| `endpoint` | The endpoint URL with no path. The node requires it, even for AWS. |
| `credentialsSecretRef` | An immutable Secret with `access-key-id` and `secret-access-key`. |

The node's S3 client always addresses the bucket by path, so there is no switch for virtual-hosted addressing.

## The credentials Secret

Create it immutable:

```bash
kubectl -n oss-system create secret generic s3 \
  --from-literal=access-key-id=... --from-literal=secret-access-key=...
kubectl -n oss-system patch secret s3 -p '{"immutable":true}'
```

The keys reach the node as environment references; no secret value is written to a spec, ConfigMap or the status. The operator pins the Secret's UID in the revision.

To rotate keys, create a new Secret under a new name and point `credentialsSecretRef` at it; the Pods roll at once. A Secret deleted and recreated under the same name is noticed within about 30 s, but while an old Pod on the same Kubernetes node still uses it, the kubelet can hand new Pods the old data. Rotate by name.

## When an instance is deleted

Deleting the instance removes its Pods, Services, disruption budgets, ConfigMaps and membership access objects. The `<instance-uid>/` prefix stays in the bucket; removing it is the platform's job. A new instance cannot use it: the prefix comes from the UID, and a recreated instance gets a new one. [Protect the data](data-safety.md) covers guarding instances against deletion and protecting the bucket.

Back to [Configure an instance](../configure.md).
