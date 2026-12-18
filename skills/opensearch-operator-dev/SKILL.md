---
name: opensearch-operator-dev
description: Implement or review OpenSearch Serverless Operator changes against the Rust oss-node, with the evidence they need.
---

# Operator development

Read `docs/design/rust-only.md` and the code it names. Check node behaviour in
the `oss-node` source before relying on it: which keys are node settings and
which are cluster settings, what the node refuses at boot, and what it reads
only at start.

For state changes, persist intent before an external effect, re-read
authoritative state after an ambiguous outcome, and guard owner and Pod
identity. Choose tests that can disprove the change: unit tests for rendering
and planning, envtest (`-tags envtest`, `KUBEBUILDER_ASSETS`) for admission
and reconcile behaviour, and a real cluster with an S3-compatible store for
scheduling, probes, drain and traffic (`tools/smoke.sh` is the baseline). A new check is seen failing before it
is trusted.

Regenerate the CRD with controller-gen after an API change. Update the design
doc when a change alters a rule or a decision. Never report an unrun test or
cluster check as passed.
