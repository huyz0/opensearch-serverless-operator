# Security model

This page says what is protected by default, what is not, and what you should add around an instance. The short answer: turning on `security` authenticates every request, but traffic is encrypted only on the listeners you add with `edge`, node-to-node traffic is signed rather than encrypted, and the operator keeps a NetworkPolicy only when `spec.networkPolicy` asks for one. Set `networkPolicy`, and with `edge.tls` set `plainHTTP: PodOnly`.

## Ports and what guards them

| Port | Served | Exposed on | Encrypted | Authenticated |
|---|---|---|---|---|
| 9200 | plain HTTP/1.1, always | both client Services | no | with `security`: yes, Basic or any backend you configure; without it: no |
| `edge.tls` port | HTTPS, HTTP/1.1 and HTTP/2 | both client Services | yes | as 9200, plus client certificates with `clientCASecretRef` |
| `edge.h2c`, `edge.grpc`, `edge.h3` ports | clear-text HTTP/2, gRPC (TLS when `tls` is set), HTTP/3 | both client Services | h2c: no; gRPC and h3: with `tls` | as 9200 |
| 9300 | node-to-node transport | the headless `<name>-transport` Service | **no** | every request carries an HMAC under a cluster secret kept in the bucket, inside a time window, with replay protection |

The node always serves 9200: the probes, the drain and the operator's cluster settings PUT use it. With `security` on, a client that uses 9200 sends its password in clear text. Two settings keep clients off it:

- `edge.tls.plainHTTP: PodOnly` takes 9200 off both role Services, so clients that go through them can only use TLS (`h2c`, clear text too, cannot be set with it). The operator then sends its settings PUT to a Ready ingest Pod's IP instead of the Service. Pods are not rolled. It is not the default because it breaks clients that use 9200 today.
- `networkPolicy` (below) then keeps other Pods from reaching 9200 on a Pod IP.

## Recommended NetworkPolicy

Nothing restricts which Pods can reach the node ports unless you ask. With `spec.networkPolicy` set, the operator keeps one NetworkPolicy, `<name>-nodes`, over the instance's Pods, puts it back if it is edited, and removes it when the field goes. It never rolls Pods.

```yaml
spec:
  edge:
    tls: {port: 9443, secretRef: {name: edge-tls}, plainHTTP: PodOnly}
  networkPolicy:
    clients:      # may use the client ports; leave out to admit any source
      - namespaceSelector: {matchLabels: {oss-client: "true"}}
    metrics:      # may scrape 9200
      - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}
```

The policy admits, for ingress only:

| From | Ports |
|---|---|
| the instance's own Pods | every port, so transport on 9300 is open only to them |
| the operator's Pods (`--operator-pod-labels`, default `app.kubernetes.io/name=oss-operator`, in `--operator-namespace`) | 9200, for the settings PUT |
| `clients`, or any source when it is empty | 9200 unless `plainHTTP` is `PodOnly`, and the edge ports (h3 over UDP) |
| `metrics` | 9200 |

`networkPolicy: {}` is the least you should set: it changes nothing for clients and locks transport to the instance. It is not on by default, because anything else that dials 9300, such as nodes run outside the operator on the same bucket, would be cut off on an operator upgrade.

Probes run inside the Pod (exec) or, without `security`, come from the kubelet, which most network plugins admit (Calico and Cilium do by default); check yours. A metrics peer can call the whole API on 9200, because metrics and the API share the port; with `security` on it still needs credentials. If you also restrict egress with a policy of your own, allow DNS (port 53, UDP and TCP), the peers on 9200 and 9300, the bucket endpoint, and the Kubernetes API server (only with `membership: kubernetes`). A network plugin that does not enforce NetworkPolicy leaves every port open, and the operator cannot tell.

## Credentials and Secrets

- **The bucket.** The node signs requests with a static access key from an immutable Secret, passed as environment references; no value is written to a ConfigMap, the spec or the status. The node has no support for temporary credentials (IAM roles for service accounts, Pod Identity, STS session tokens), so rotate the key by creating a new Secret under a new name ([Store and credentials](../guides/store.md)). Give the key access to the instance's bucket only: on AWS, `s3:GetObject`, `s3:PutObject` and `s3:DeleteObject` on `arn:aws:s3:::<bucket>/*` and `s3:ListBucket` on the bucket.
- **The admin user.** With `security`, the immutable admin Secret holds the username, the password and its bcrypt hash. The node reads only the hash; the operator and the probe helper use the password. Other users, roles and backends (JWT, OIDC, SAML, LDAP, client certificates) are the security plugin's configuration; see [Security](../guides/security.md).
- **Settings values.** `${VAR}` in a node setting may name any variable of the Pod's environment, which includes the credentials. Whoever can edit the instance can already mount any Secret in the namespace, so this adds no access, but treat edit rights on an `OpenSearchServerless` as rights to its Secrets.

## Data at rest

The node sends no server-side encryption headers. Turn on the bucket's default encryption (SSE-S3 or SSE-KMS on AWS, or the store's equivalent); every object the node writes is then encrypted under it. The page cache on each Pod's `data` volume holds plaintext copies of recently read data and goes when the Pod goes; put the pools on nodes with encrypted local disks if that matters to you. A `Persistent` page cache outlives its Pods and keeps pages of deleted indices until they are evicted: use an encrypted StorageClass.

## The operator's own access

The operator watches one namespace and holds a namespaced Role. It never lists Secrets, reads only the Secrets an instance names (the credentials Secret too, to check it, but it never uses the key), and caches Pods, ConfigMaps, Services, disruption budgets and NetworkPolicies only when they carry an instance's label. It never calls the bucket. [Operator flags and permissions](../reference/operator.md) lists every verb.

Node Pods run as UID 10001, non-root, with a read-only root filesystem, no capabilities and the runtime default seccomp profile. No service account token is mounted unless `membership: kubernetes` needs one.

## Plugins

A native plugin is a shared library loaded into the node's process: it can do anything the node can. The operator copies it from a digest-pinned image, and the node checks each library's `sha256` or signature against `pluginPolicy` before loading it. Only list plugin images you trust as much as the node image. See [Plugins](../guides/plugins.md).

Back to [Architecture](../architecture.md).
