# OpenSearch Serverless Operator

A Kubernetes operator for the Rust [`oss-node`](https://github.com/huyz0/opensearch-serverless):
stateless ingest and search pools per availability zone over an S3-compatible
bucket, with rollouts that drain each node before it goes.

- [Documentation site](https://huyz0.github.io/opensearch-serverless-operator/)
- [Install](config/rust/README.md)
- [Rust-only operator design](docs/design/rust-only.md)
- [Node image](runtime/README.md)

## Develop

```sh
go test ./...
KUBEBUILDER_ASSETS=<envtest assets> go test -tags envtest ./api/... ./internal/...
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.17.3 object crd paths=./api/v1alpha2 output:crd:artifacts:config=config/generated-v1alpha2
```

`tools/smoke.sh` boots the operator and a secured instance on the current
kubectl context and writes and searches; its header lists the images, store
and bucket it needs. CI runs it on kind with RustFS (`.github/workflows/smoke.yaml`).

## Preview the documentation site

The site is Docusaurus, in `site/`. It needs Node.js 22 or later.

```sh
site/build.sh                 # build into site/book and check links and reading paths
cd site && npm start          # live preview
```

Licensed under the [Apache License, Version 2.0](LICENSE).
