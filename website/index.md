# OpenSearch Serverless Operator

Run the Java OpenSearch Serverless runtime on Kubernetes with separate search
and indexing fleets, per-zone capacity, and a shared remote store.

[Start the secure Kind quickstart](guide/quickstart.md){ .md-button .md-button--primary }
[Explore the architecture](architecture.md){ .md-button }

## What the operator does

The operator reconciles individual Pods, role Services, disruption budgets,
and fleet operations. Declare how many search and index Pods should run in
each zone, then give clients a stable endpoint for each role. The Java
runtime manages shard ownership and stores durable data in a platform-supplied
S3-compatible bucket.

<div class="grid cards" markdown>

-   **Plan capacity per zone**

    Set separate search and indexing targets, serving floors, and warm spares.
    [Placement and other features](features.md#placement-and-capacity)

-   **Change which fleet serves traffic**

    Stage a compatible candidate and promote or roll back using a named
    operation. [Fleet changes](guide/rollouts.md)

-   **Find the reason for a hold**

    Read the instance, operation, and endpoint observations before retrying
    a change. [Diagnose and recover](guide/operations.md)

</div>

## Where to start

The secure development profile has been exercised locally in Kind with HTTPS
and Basic Auth. Start there to verify an authenticated index write and search.
Check the [support matrix](support.md) before choosing a provider, runtime,
plugin, or rollout mode.
