# Support

The operator is in active development and its API is `v1alpha2`, so fields can still change between releases. This page lists what it has been tested with.

| Area | State |
|---|---|
| Kubernetes | tested with envtest 1.32, on k3s in a sandbox, and on kind v0.27 in CI |
| Store | S3-compatible with path-style addressing; tested with RustFS 1.0.0 |
| Node | a release is tested with the `opensearch-serverless` commit in [`runtime/NODE_REF`](https://github.com/huyz0/opensearch-serverless-operator/blob/main/runtime/NODE_REF), and its notes give the digest; CI on main builds `oss-node` from `opensearch-serverless` main. `oss-rust-drain` comes from the operator's own commit |
| Upgrades | forward, one release at a time; rolling back is not tested ([Upgrade, scale, rotate and delete](guides/day-two.md#roll-back)) |
| API | `serverless.opensearch.org/v1alpha2` |
| Runtime | the Rust node only; the Java serverless shell is not supported |

Numbers measured on k3s or kind with RustFS are provisional. Report problems as [GitHub issues](https://github.com/huyz0/opensearch-serverless-operator/issues).

Back to the [Reference](reference.md).
