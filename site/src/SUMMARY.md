# Summary

[Overview](introduction.md)

# Getting started

- [Get started](get-started.md)
  - [Try it on kind with RustFS](guides/local-cluster.md)
  - [Features](features.md)
  - [Coming from OpenSearch](learn/coming-from-opensearch.md)

# How it works

- [Architecture](architecture.md)
  - [Writes, reads and the bucket](learn/data-path.md)
  - [Pools, zones and floors](learn/pools-and-zones.md)
  - [Revisions and rollouts](learn/rollouts.md)
  - [Probes, drain and Pod shape](learn/node-pods.md)
  - [Security model](learn/security-model.md)

# Configure

- [Configure an instance](configure.md)
  - [Store and credentials](guides/store.md)
  - [Node and cluster settings](guides/settings.md)
  - [Resources and placement](guides/placement.md)
  - [Keep page caches across restarts](guides/cache-volumes.md)
  - [Security](guides/security.md)
  - [Listeners](guides/edge.md)
  - [Kubernetes membership](guides/membership.md)
  - [Plugins](guides/plugins.md)
  - [Storage mode EBS](guides/ebs-mode.md)
  - [Capacity, limits and scaling](guides/capacity.md)
  - [Connect clients](guides/clients.md)

# Operate

- [Operations](operations.md)
  - [Status and conditions](guides/status.md)
  - [Failure handling](guides/failures.md)
  - [Upgrade, scale, rotate and delete](guides/day-two.md)
  - [Protect the data](guides/data-safety.md)
  - [Monitoring and alerts](guides/monitoring.md)
  - [Troubleshooting](guides/troubleshooting.md)

# Reference

- [Reference](reference.md)
  - [API: OpenSearchServerless](reference/api.md)
  - [Operator flags and permissions](reference/operator.md)
  - [Install manifests](reference/install.md)
  - [Node image](reference/node-image.md)
  - [Design: the Rust-only operator](reference/design.md)
  - [Glossary](reference/glossary.md)
  - [Support](support.md)

# Build and contribute

- [Develop the operator](develop.md)
