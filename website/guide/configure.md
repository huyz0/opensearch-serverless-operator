# Configure an instance

## Node and cluster settings

Put node-local keys in `nodeSettings`, values from Secrets in
`secretSettings`, and operational knobs in `clusterSettings`:

```yaml
spec:
  nodeSettings:
    serverless.node.edge_threads: "3"
  clusterSettings:
    serverless.store.get_hedge.enabled: true
```

A node-settings change rolls Pods; a cluster-settings change does not.

## Security

```yaml
spec:
  security:
    adminSecretRef: {name: admin}
```

The Secret must be immutable and hold `username`, `password` and a bcrypt
`password-hash` of that password. To change the password, create a new
Secret under a new name and point `adminSecretRef` at it; the Pods roll. Do
not delete and recreate a Secret under the same name: the kubelet caches
an immutable Secret while a Pod on the node still uses it, so new Pods on
that node can start on the old data. The same holds for the store
credentials Secret.

## Listeners

```yaml
spec:
  edge:
    tls: {port: 9443, secretRef: {name: edge-tls}}
    h2c: {port: 9280}
    grpc: {port: 9290}
    h3: {port: 9443}
```

The edge reserves its buffers at start; with gRPC and HTTP/3 on default
limits, request about 2Gi of memory per Pod.

## Kubernetes membership

```yaml
spec:
  membership: kubernetes
```

Set it at creation; it cannot change. The first Pods start on lease
membership, and the operator rolls them once after persisting the provider.

## Plugins

```yaml
spec:
  plugins:
    - {name: echo, image: registry/echo-plugin@sha256:...}
  pluginPolicy:
    plugins:
      - id: echolib
        tier: native
        library: /etc/oss-plugins/echo/libecho.so
        sha256: <sha256 of the library>
```

A plugin image keeps world-readable files under `/plugin/`. WASM and gRPC
plugins need only the policy.
