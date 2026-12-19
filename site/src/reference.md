# Reference

These pages are for looking things up. The API reference is written from `api/v1alpha2/types.go`; the install, node image and design pages are the repository's own files, copied into the site when it is built so they never drift.

| Page | What it holds |
|---|---|
| [API: OpenSearchServerless](reference/api.md) | every spec and status field, its default and its limits |
| [Operator flags and permissions](reference/operator.md) | command-line flags, the Deployment, and what the operator may touch |
| [Install manifests](reference/install.md) | `config/rust/README.md` |
| [Node image](reference/node-image.md) | `runtime/README.md`: what the node image must contain |
| [Design: the Rust-only operator](reference/design.md) | `docs/design/rust-only.md`: rules, decisions and their reviews, open follow-ups |
| [Glossary](reference/glossary.md) | the terms the site and the node's logs use |
| [Support](support.md) | tested Kubernetes versions, stores and node versions |

Back to the [overview](introduction.md).
