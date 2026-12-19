# Node image

`Dockerfile.rust` builds the `oss-node` image the operator runs. Build it from
the repository root with a Linux `oss-node` binary staged at
`runtime/staged-rust/oss-node` and a digest-pinned runtime base:

```sh
docker build -f runtime/Dockerfile.rust --build-arg RUST_BASE=<base@sha256:...> -t <registry>/oss-node .
```

The image holds:

- `/usr/local/bin/oss-node`, the entrypoint. Build it with the Cargo features
  the instance uses: `reader,writer,coordinator` always, `edge` for
  `spec.edge`, `kubernetes` for `membership: kubernetes`, `plugins-native`
  for native plugins.
- `/usr/local/bin/oss-rust-drain`, the static lifecycle helper from
  `cmd/rust-drain`: the preStop drain, the readiness probe when security is
  on, the startup and liveness probe (`live`), and the copier that delivers
  plugin files. Build it from the same commit as the operator. A helper from
  before `live` existed fails both probes: upgrade the node image first, then
  the operator, or new Pods never become Ready (the rollout waits, and the
  old Pods keep serving).

It runs as UID and GID 10001 with a read-only root filesystem; the operator
mounts every writable path.

## Releases

A `v*` tag runs `.github/workflows/release.yaml`. It builds `oss-node` in
release mode with every feature (`reader,writer,coordinator,edge,kubernetes,plugins-native`)
from the huyz0/opensearch-serverless commit in [`NODE_REF`](NODE_REF), builds
this image and the operator image, and boots them on kind with RustFS through
`tools/smoke.sh`. Only images that pass are copied by digest to
`ghcr.io/huyz0/oss-node` and `ghcr.io/huyz0/oss-operator`, with build
provenance and an SPDX SBOM attested. The GitHub release gets `install.yaml`
and `instance.example.yaml` from `tools/release-manifests.sh`.

To move the node commit, change `NODE_REF` and refresh
`internal/rust/node_settings.txt` from that commit; Verify checks that they
match. Run Smoke by hand with that `node_ref` before tagging.
