# Develop the operator

The operator is Go: `api/v1alpha2` is the API, `internal/rust` the controller, `cmd/oss-operator` the manager and `cmd/rust-drain` the node image's lifecycle helper. Read [Design: the Rust-only operator](reference/design.md) before changing behaviour, and check node behaviour in the `oss-node` source before relying on it: which keys are node settings and which are cluster settings, what the node refuses at boot, and what it reads only at start.

## Tests

| Layer | Command | Covers |
|---|---|---|
| Unit | `go test ./...` | rendering, planning, crash messages, settings |
| envtest | `KUBEBUILDER_ASSETS=<assets> go test -tags envtest ./api/... ./internal/...` | admission (CEL) and reconcile behaviour against a real API server |
| Smoke | `tools/smoke.sh` | a real cluster with an S3-compatible store: scheduling, probes, drain, traffic |
| Failure scenarios | `go test -tags e2e -count=1 -timeout 110m -v ./test/e2e` | Chaos Mesh scenarios on kind, see [Failure handling](guides/failures.md). Needs the kind, RustFS and Chaos Mesh setup from `smoke.yaml` and `KIND_CLUSTER`, `RUSTFS_CONTAINER`, `RUSTFS_IP`, `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `NODE_IMAGE` and `CHAOS_BUCKET` |

Without `-tags envtest` and `KUBEBUILDER_ASSETS` the envtest tests are skipped silently; use `setup-envtest` 1.32.0 for the assets. A new check is seen failing before it is trusted, and an unrun test is never reported as passed.

## Regenerate the CRD

After an API change:

```bash
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.17.3 object crd \
  paths=./api/v1alpha2 output:crd:artifacts:config=config/generated-v1alpha2
```

CI regenerates it and fails on any difference. `api/v1alpha2/owned.go` lists the node setting keys the operator owns, and a test holds the CEL rules to it.

## CI

| Workflow | Runs |
|---|---|
| Verify | gofmt, CRD and deep-copy drift, `go vet`, unit tests under the race detector, the PR-footer tool's test, envtest, the operator image and the drain helper build, the install manifests, shellcheck |
| Smoke | kind, RustFS and a freshly built `oss-node`: `tools/smoke.sh` and the failure scenarios, on main, nightly, on demand and on pull requests that touch code |
| Documentation | builds and checks this site on pull requests and pushes that touch `site/`, `docs/` or the copied READMEs; publishes it to GitHub Pages from main |

## This site

The site is Docusaurus, in `site/`, with the same layout and style as the Lucene-RS handbook. Pages are Markdown under `site/src/`; `site/src/SUMMARY.md` is the sidebar. The reference pages for install, node image and design are copied from the repository by `site/prepare.js`, so edit their source files.

```bash
site/build.sh                         # install, build into site/book, check
cd site && npm start                  # live preview
```

`site/check.py` fails the build on a broken link or anchor, a sidebar page missing from the build, a page that does not open with a paragraph, or a page that cannot be reached from the overview or cannot lead back to it.

Back to the [overview](introduction.md).
