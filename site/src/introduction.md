---
slug: /
---

# OpenSearch Serverless Operator

The operator runs the Rust [`oss-node`](https://github.com/huyz0/opensearch-serverless) on Kubernetes. You declare one `OpenSearchServerless` object, with the node image, an S3-compatible bucket and how many ingest and search Pods each availability zone runs. The operator creates the Pods, Services and disruption budgets, rolls the Pods when their configuration changes, writers one at a time and then one Pod per search zone, each drained before it goes, and persists operational settings through the node's settings API.

Nodes own no data. The bucket is the only durable store, so a lost Pod or a lost zone costs a cold start, not data, and the operator keeps no state of its own beyond the instance's status. [Writes, reads and the bucket](learn/data-path.md) shows how.

## Find your starting point

- New to this system but not to OpenSearch? Read [Coming from OpenSearch](learn/coming-from-opensearch.md) first, and keep the [Glossary](reference/glossary.md) at hand.
- [Install the operator and run an instance](get-started.md), or [try it on a laptop with kind and RustFS](guides/local-cluster.md).
- [See what it manages](features.md) and [how a reconcile pass works](architecture.md).
- [Configure an instance](configure.md): the store, settings, security, listeners, membership and plugins.
- [Operate it](operations.md): read the status, ride out failures, upgrade, roll back and scale, protect the data, monitor and troubleshoot.
- Before production, read [Security model](learn/security-model.md) and [Protect the data](guides/data-safety.md): by default plain HTTP stays open inside the cluster and nothing restricts transport, and a recreated instance needs its old prefix to find its data.
- [Look up a field](reference/api.md) in the API reference, or [build and test the operator](develop.md).

## What it does

| You declare | The operator |
|---|---|
| `spec.image`, pinned by digest | Starts every node Pod from it and rolls the fleet when it changes |
| `spec.store.s3` | Points every node at the bucket, under the instance's UID or the `prefix` you give |
| `spec.ingest`, `spec.search` | Runs each pool's zones at their `replicas`, never below their `minServing` floor |
| `nodeSettings`, `secretSettings`, `files` | Renders `opensearch.yml` per pool and revision, with secrets as environment references |
| `clusterSettings` | Persists them with `PUT _cluster/settings`, without restarting anything |
| `security`, `edge`, `membership`, `plugins` | Turns on the node's security plugin, extra listeners, Kubernetes discovery and native plugins |
| `networkPolicy` | Keeps a NetworkPolicy that locks transport to the instance and, optionally, client ports to the clients you list |

## In one picture

```mermaid
flowchart LR
    Op[oss-operator] -->|Pods, Services, PDBs, ConfigMaps| K8s[Kubernetes API]
    Op -->|PUT _cluster/settings| Ingest
    Clients --> IngestSvc[ingest Service] --> Ingest[ingest Pods]
    Clients --> SearchSvc[search Service] --> Search[search Pods]
    Ingest --> S3[(S3-compatible bucket)]
    Search --> S3
    Ingest <-->|transport| Search
```

The API is `serverless.opensearch.org/v1alpha2`. It targets the Rust node only; the Java serverless shell is not a supported runtime. See [Support](support.md) for tested versions.
