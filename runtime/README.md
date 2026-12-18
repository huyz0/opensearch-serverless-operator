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
