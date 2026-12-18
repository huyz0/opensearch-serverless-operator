# OpenSearch Serverless Operator

Run the Rust `oss-node` on Kubernetes: stateless ingest and search pools in
each availability zone over one S3-compatible bucket, rolled one drained Pod
at a time.

[Install and run an instance](guide/quickstart.md){ .md-button .md-button--primary }
[How it works](architecture.md){ .md-button }

## What the operator does

You declare an `OpenSearchServerless` instance: the node image by digest, the
bucket, and how many ingest and search Pods each zone runs. The operator
renders each pool's `opensearch.yml`, creates the Pods, Services and
disruption budgets, rolls Pods when the configuration changes, and persists
`clusterSettings` through the node's settings API. Nodes own no data; the
bucket is the only durable store.

<div class="grid cards" markdown>

-   **Pools per zone**

    Separate ingest and search pools, each zone with its replica count and
    serving floor. [Features](features.md#pools-and-zones)

-   **Node features**

    The security plugin, TLS, h2c, gRPC and HTTP/3 listeners, Kubernetes
    membership and native plugins. [Configure an instance](guide/configure.md)

-   **Status that says why**

    Conditions name the step a rollout waits on and quote a crashing node's
    refusal. [Diagnose](guide/operations.md)

</div>
