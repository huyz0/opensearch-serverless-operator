# Security model

This page says what is protected by default, what is not, and what you should add around an instance. The short answer: turning on `security` authenticates every request, but traffic is encrypted only on the listeners you add with `edge`, node-to-node traffic is signed rather than encrypted, and the operator creates no NetworkPolicy. Plan the network around that.

## Ports and what guards them

| Port | Served | Exposed on | Encrypted | Authenticated |
|---|---|---|---|---|
| 9200 | plain HTTP/1.1, always | both client Services | no | with `security`: yes, Basic or any backend you configure; without it: no |
| `edge.tls` port | HTTPS, HTTP/1.1 and HTTP/2 | both client Services | yes | as 9200, plus client certificates with `clientCASecretRef` |
| `edge.h2c`, `edge.grpc`, `edge.h3` ports | clear-text HTTP/2, gRPC (TLS when `tls` is set), HTTP/3 | both client Services | h2c: no; gRPC and h3: with `tls` | as 9200 |
| 9300 | node-to-node transport | the headless `<name>-transport` Service | **no** | every request carries an HMAC under a cluster secret kept in the bucket, inside a time window, with replay protection |

Port 9200 stays open when `edge.tls` is set: the operator uses it for the readiness probe and the cluster settings PUT, and the Services expose it. With `security` on, a client that uses 9200 sends its password in clear text. Keep 9200 inside the cluster and give external clients only the TLS port.

## Recommended NetworkPolicy

Nothing restricts which Pods can reach the node ports unless you add a policy. A starting point, for an instance named `demo` in `oss-system`, that lets nodes talk to each other, lets the operator reach 9200, and lets only Pods labelled `oss-client: "true"` in namespaces labelled `oss-client: "true"` use the client ports:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: demo-nodes, namespace: oss-system}
spec:
  podSelector:
    matchLabels: {serverless.opensearch.org/instance: demo}
  policyTypes: [Ingress]
  ingress:
    - from:   # peers: transport and forwarded HTTP
        - podSelector:
            matchLabels: {serverless.opensearch.org/instance: demo}
    - from:   # the operator: settings PUT on 9200
        - podSelector:
            matchLabels: {app.kubernetes.io/name: oss-operator}
      ports: [{port: 9200}]
    - from:   # clients
        - namespaceSelector:
            matchLabels: {oss-client: "true"}
          podSelector:
            matchLabels: {oss-client: "true"}
      ports: [{port: 9443}]
```

Add your ingress controller and your metrics scraper as further `from` entries. Probes run inside the Pod (exec) or from the kubelet, so they need no rule on most network plugins. The example restricts ingress only. If you also restrict egress, allow DNS (port 53, UDP and TCP), the peers on 9200 and 9300, the bucket endpoint, and the Kubernetes API server (only with `membership: kubernetes`). Clients on the h2c, gRPC or h3 ports, and a metrics scraper on 9200, need rules of their own; h3 is UDP. Test a policy on a non-production instance first: a node that cannot reach its peers on 9300 still serves, but forwards fail.

## Credentials and Secrets

- **The bucket.** The node signs requests with a static access key from an immutable Secret, passed as environment references; no value is written to a ConfigMap, the spec or the status. The node has no support for temporary credentials (IAM roles for service accounts, Pod Identity, STS session tokens), so rotate the key by creating a new Secret under a new name ([Store and credentials](../guides/store.md)). Give the key access to the instance's bucket only: on AWS, `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on `arn:aws:s3:::<bucket>/*` and `s3:ListBucket` on the bucket.
- **The admin user.** With `security`, the immutable admin Secret holds the username, the password and its bcrypt hash. The node reads only the hash; the operator and the probe helper use the password. Other users, roles and backends (JWT, OIDC, SAML, LDAP, client certificates) are the security plugin's configuration; see [Security](../guides/security.md).
- **Settings values.** `${VAR}` in a node setting may name any variable of the Pod's environment, which includes the credentials. Whoever can edit the instance can already mount any Secret in the namespace, so this adds no access, but treat edit rights on an `OpenSearchServerless` as rights to its Secrets.

## Data at rest

The node sends no server-side encryption headers. Turn on the bucket's default encryption (SSE-S3 or SSE-KMS on AWS, or the store's equivalent); every object the node writes is then encrypted under it. The page cache on each Pod's `data` volume holds plaintext copies of recently read data and goes when the Pod goes; put the pools on nodes with encrypted local disks if that matters to you.

## The operator's own access

The operator watches one namespace and holds a namespaced Role. It never lists Secrets, reads only the Secrets an instance names (the credentials Secret too, to check it, but it never uses the key), and caches Pods, ConfigMaps, Services and disruption budgets only when they carry an instance's label. It never calls the bucket. [Operator flags and permissions](../reference/operator.md) lists every verb.

Node Pods run as UID 10001, non-root, with a read-only root filesystem, no capabilities and the runtime default seccomp profile. No service account token is mounted unless `membership: kubernetes` needs one.

## Plugins

A native plugin is a shared library loaded into the node's process: it can do anything the node can. The operator copies it from a digest-pinned image, and the node checks each library's `sha256` or signature against `pluginPolicy` before loading it. Only list plugin images you trust as much as the node image. See [Plugins](../guides/plugins.md).

Back to [Architecture](../architecture.md).
