# Rust-only operator (v1alpha2)

Installs `cmd/oss-operator` into `oss-system`, watching that namespace only.

```bash
kubectl apply -f config/generated-v1alpha2/   # the CRD; not alongside generated-dev
kubectl apply -k config/rust
kubectl apply -f config/rust/instance.example.yaml
```

Set the Deployment's image to a digest built from `cmd/oss-operator`. Nodes
must carry `topology.kubernetes.io/zone` labels that match the zone names in
the instance. See [Rust-only operator](../../docs/design/rust-only.md).

The node image must hold `oss-node` at `/usr/local/bin/oss-node` and the
lifecycle helper built from `cmd/rust-drain` at
`/usr/local/bin/oss-rust-drain`: the preStop drain runs it, and with
`security` set so does the readiness probe. With `security`, the admin Secret
must be immutable and hold `username`, `password` and `password-hash` (bcrypt).
