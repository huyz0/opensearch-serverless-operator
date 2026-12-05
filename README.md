# OpenSearch Serverless Operator

Read the [project documentation](https://huyz0.github.io/opensearch-serverless-operator/)
for the overview, feature scope, architecture, and user guide.

Follow [Deploy and change your first instance](docs/implementation/first-instance.md)
to verify the two routes, preview per-AZ capacity changes, and inspect
blue/green promotion and rollback.

For a new isolated development instance, start with the [Rust runtime guide](docs/implementation/rust-runtime.md).
Existing Java instances keep their runtime; the secure Java path remains available.

Build and run the current implementation with the
[HTTPS and Basic Auth development install](config/operator-dev-secure/README.md).
The [plain HTTP development install](config/operator-dev/README.md) is
available for isolated tests.
Use the [day-two runbook](docs/implementation/day-two.md) to triage a running development instance.

Start with the [high-level architecture](docs/design/README.md), then follow the detailed design for Kubernetes APIs, Pod lifecycle, placement and recovery, traffic and security, and delivery. The [research index](docs/research/README.md) records the Java source baseline and comparison studies behind the design.

The [implementation plan](docs/implementation/README.md) defines milestones, task dependencies and acceptance evidence. The [software design description](docs/implementation/sdd.md) records the implementation boundaries.

The `pkg/podlifecycle` package provides workload-neutral Pod lifecycle types and operations.

## Preview the documentation site

```sh
python -m pip install -r requirements-docs.txt
python -m mkdocs build --strict
python -m mkdocs serve
```

Edit the overview and guides in `website/`. The site also renders the
repository documentation and install READMEs directly from their source
paths. The documentation workflow validates pull requests and deploys
`main` through GitHub Pages.

Licensed under the [Apache License, Version 2.0](LICENSE).
