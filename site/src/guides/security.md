# Security

Setting `security` turns on the node's native security plugin, with an admin user from a Secret you provide. The node then authenticates every request, including its own readiness and drain routes, so the operator switches the readiness probe from an HTTP GET to the `oss-rust-drain` helper. The preStop drain and the startup and liveness probes always use the helper, and it sends the admin credentials from the Pod's environment when they are set.

```yaml
spec:
  security:
    adminSecretRef: {name: admin}
```

## The admin Secret

The Secret must be immutable and hold three keys:

| Key | Used by |
|---|---|
| `username` | the node (admin user), the operator and the helper |
| `password-hash` | the node: a bcrypt hash of `password` |
| `password` | the operator's own calls (the cluster settings PUT) and the helper's probes and drain |

```bash
hash=$(printf '%s' "$PASSWORD" | go run ./cmd/bcrypt-hash)
kubectl -n oss-system create secret generic admin \
  --from-literal=username=admin --from-literal=password="$PASSWORD" \
  --from-literal=password-hash="$hash"
kubectl -n oss-system patch secret admin -p '{"immutable":true}'
```

`cmd/bcrypt-hash` reads the password from standard input, so it never appears in a process listing.

The operator checks the password against the hash once per Secret UID. On a mismatch it reports `Ready=False` with reason `CredentialsUnavailable` instead of rolling out Pods that would never pass their probes behind a 401.

## Rotate the admin password

Create a new Secret under a new name and point `adminSecretRef` at it; the Pods roll. Do not delete and recreate a Secret under the same name. The kubelet caches an immutable Secret while a Pod on that Kubernetes node still uses it, so new Pods on that node can start on the old data. In a sandbox this showed up as 401s on the probes and then a 429 lockout. The same rule holds for the store credentials Secret.

## Beyond the admin user

The plugin's other authentication backends (JWT, OIDC, SAML, LDAP, proxy, client certificates) and audit sinks are node settings. Set them with `nodeSettings`, their secrets with `secretSettings`, and their files (CA certificates, metadata) with `files`; see [Node and cluster settings](settings.md). Client certificates on the HTTPS listener are set with `edge.tls.clientCASecretRef`; see [Listeners](edge.md).

Back to [Configure an instance](../configure.md).
