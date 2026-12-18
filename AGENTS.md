# Operator development

The operator runs the Rust `oss-node`: `api/v1alpha2` is the API,
`internal/rust` the controller, `cmd/oss-operator` the manager and
`cmd/rust-drain` the node image's lifecycle helper. Read
[Rust-only operator](docs/design/rust-only.md) before changing behaviour and
follow `skills/opensearch-operator-dev/SKILL.md`.
