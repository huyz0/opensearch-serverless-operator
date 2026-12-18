# Try it on kind with RustFS

The repository's smoke test boots the operator and a secured instance on any kubectl context, writes a document and finds it with a search. CI runs it on a two-zone kind cluster against RustFS on every change to the code, and you can run the same script against a cluster of your own that has a node labelled `topology.kubernetes.io/zone=zone-a` (the zone the script's instance uses). Numbers from kind or k3s with RustFS are provisional: they compare runs, they do not predict production.

## What CI sets up

[`.github/workflows/smoke.yaml`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/.github/workflows/smoke.yaml) does this, and is the recipe to copy:

1. Builds `oss-node` from `opensearch-serverless` main with the features the instance needs, and the node image from `runtime/Dockerfile.rust`.
2. Starts a local registry on port 5001, a kind cluster whose nodes are labelled with two zones, and RustFS 1.0.0 (pinned by digest) on the kind network.
3. Creates the bucket with a signed `PUT`.
4. Builds the operator image and pushes both images to the local registry.
5. Runs `tools/smoke.sh`, then installs Chaos Mesh and runs the [failure scenarios](failures.md).

## Run the smoke script

The script needs `kubectl`, `go` (it hashes the admin password with `cmd/bcrypt-hash`), `jq` and `curl`, and an existing bucket.

```bash
export OPERATOR_IMAGE=localhost:5001/oss-operator@sha256:...
export NODE_IMAGE=localhost:5001/oss-node@sha256:...
export S3_ENDPOINT=http://<rustfs address as Pods reach it>:9000
export S3_BUCKET=smoke S3_ACCESS_KEY=... S3_SECRET_KEY=...
tools/smoke.sh
```

Optional: `SMOKE_NAME` (instance name, default `smoke`), `SMOKE_TIMEOUT` (seconds to wait for `Ready`, default 900) and `SMOKE_PORT` (local port for the port-forward, default 19200). On failure the script prints the instance, Pods, events and the operator's log.

## Notes for a sandbox

- The S3 endpoint must be reachable from the Pods, not only from your shell. With RustFS on the host, use the node's IP rather than `localhost`.
- If the kind node cannot run containers (for example `runc` is refused permission to set `oom_score_adj`), k3s with a containerd template that sets `restrict_oom_score_adj = true` works.
- Never delete and recreate an immutable Secret under the same name while old Pods remain; see [Security](security.md#rotate-the-admin-password).

Back to [Get started](../get-started.md).
