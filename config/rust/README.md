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
