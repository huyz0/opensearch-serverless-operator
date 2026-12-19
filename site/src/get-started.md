# Get started

This page installs the operator into the `oss-system` namespace and runs a small instance with one ingest Pod and two search Pods. It takes a few minutes once the images exist. To try it without a cloud account, [run the same steps on kind with RustFS](guides/local-cluster.md).

## What you need

- A Kubernetes cluster whose nodes carry `topology.kubernetes.io/zone` labels. The zone names you use in the instance must match them exactly.
- The images. Each [release](https://github.com/huyz0/opensearch-serverless-operator/releases) publishes both to `ghcr.io`, tested together on kind: the operator, and an `oss-node` built with every feature and the `oss-rust-drain` helper. To build your own instead, use the repository's `Dockerfile` and [`runtime/Dockerfile.rust`](reference/node-image.md).
- An existing S3-compatible bucket and an access key for it. The node addresses the bucket by path, so any store that serves path-style requests works.

Both images are referenced by SHA-256 digest; the API refuses a tag.

## 1. Install the CRD and the operator

From a release, in one step. Its `install.yaml` carries the CRD and the operator with its image digest set:

```bash
kubectl apply -f https://github.com/huyz0/opensearch-serverless-operator/releases/download/<version>/install.yaml
```

Its notes list the `oss-node` digest for `spec.image`, and its `instance.example.yaml` is the instance below with that digest filled in.

With images of your own, from a checkout:

```bash
kubectl apply -f config/generated-v1alpha2/
kubectl apply -k config/rust
kubectl -n oss-system set image deploy/oss-operator operator=<registry>/oss-operator@sha256:...
```

The operator watches only its own namespace (`WATCH_NAMESPACE`). Instances go in `oss-system` unless you install a second copy elsewhere. [Operator flags and permissions](reference/operator.md) lists what it may touch.

## 2. Create the store credentials

The Secret must be immutable. The operator pins its UID, so a replaced Secret is noticed and rolls the Pods.

```bash
kubectl -n oss-system create secret generic s3 \
  --from-literal=access-key-id=... --from-literal=secret-access-key=...
kubectl -n oss-system patch secret s3 -p '{"immutable":true}'
```

## 3. Apply an instance

Set the image digest, the bucket, the endpoint and your zone names:

```yaml
apiVersion: serverless.opensearch.org/v1alpha2
kind: OpenSearchServerless
metadata:
  name: demo
  namespace: oss-system
spec:
  image: registry.example/oss-node@sha256:<64 hex digits>
  store:
    s3:
      bucket: oss-demo
      region: us-east-1
      endpoint: http://rustfs.example:9000
      credentialsSecretRef: {name: s3}
  ingest:
    zones: [{name: zone-a, replicas: 1, minServing: 1}]
    resources:
      requests: {cpu: 500m, memory: 1Gi}
      limits: {memory: 1Gi}
  search:
    zones: [{name: zone-a, replicas: 2, minServing: 1}]
    resources:
      requests: {cpu: 500m, memory: 1Gi}
      limits: {memory: 1Gi}
```

The same file is [`config/rust/instance.example.yaml`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/rust/instance.example.yaml) in the repository. Each pool must request CPU and at least 768Mi of memory; the node's memory budget is 75% of the request.

## 4. Wait for Ready

```bash
kubectl -n oss-system get oss demo -w
```

`Ready` turns `True` when every zone has its replicas ready at the current revision. Until then the `Step` column names what the operator is doing, and `Ingest` and `Search` count ready Pods; [Status and conditions](guides/status.md) explains each one.

## 5. Write and search

The operator creates one Service per pool: `<name>-ingest` for writes and `<name>-search` for reads. Either answers any request, because the node forwards, but sending each kind to its own pool keeps searches off the writers.

```bash
curl -XPUT http://demo-ingest.oss-system.svc:9200/docs/_doc/1 \
  -H 'content-type: application/json' -d '{"a":"hello"}'
curl 'http://demo-search.oss-system.svc:9200/docs/_search?q=a:hello'
```

## Next steps

- [Configure the instance](configure.md): settings, security, TLS and the other listeners.
- [Connect clients](guides/clients.md) from inside and outside the cluster.
- Read [Coming from OpenSearch](learn/coming-from-opensearch.md) for how this differs from the OpenSearch you know.
- Before you keep real data in it, read [Protect the data](guides/data-safety.md).
- [Learn how rollouts work](learn/rollouts.md) before you change the image on a busy instance.
- Go back to the [overview](introduction.md).
