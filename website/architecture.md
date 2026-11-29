# Architecture

The operator manages placement and lifecycle in Kubernetes. The Java runtime
owns shard leases, writes, recovery, and search execution. The platform
supplies nodes, ingress, credentials, and the remote store.

## Control plane and workload

```mermaid
flowchart LR
    User["Instance and operation resources"] --> API["Kubernetes API"]
    API <--> Operator["Operator"]
    Operator --> Planner["Pod lifecycle planner"]
    API --> Scheduler["Kubernetes scheduler"]
    Scheduler --> Search["Search Pods by AZ"]
    Scheduler --> Index["Index Pods by AZ"]
    Search <-->|Java peer transport| Index
    Search <--> Store[("Shared S3-compatible store")]
    Index <--> Store
```

1. An `OpenSearchServerless` instance declares the desired runtime, store, and
   role/AZ capacity.
2. The namespaced operator records intent, observes resources, and reconciles
   Pods, Services, and PDBs. Its reusable Pod lifecycle package supplies
   workload-neutral planning and guarded actions.
3. The scheduler binds Pods to nodes. The platform's provisioner supplies
   nodes where configured.
4. Java processes use the store for durable state. Index Pods coordinate
   shard ownership and writes. Search Pods serve reads and warm their caches.

Planned disruption checks and infrastructure failure are different paths.
A PDB can restrict an Eviction API request, while a node or zone failure can
remove capacity before the operator acts.

## Traffic paths

```mermaid
flowchart LR
    Client["Authenticated client"] --> Edge["Platform Gateway or ingress"]
    Edge -->|Search hostname| SS["catalog-search"]
    Edge -->|Index hostname| IS["catalog-index"]
    SS --> SP["Search Pods in the serving fleet"]
    IS --> IP["Index Pods in the serving fleet"]
```

For selector-based blue/green, the platform routes to the same two stable
Services. The operator updates each Service's fleet selector as its operation
progresses. Each role can converge at a different time. Preview Services
select candidate Pods for validation before production routing changes.

With the weighted Envoy profile, HTTPRoutes send a percentage of traffic to
each fleet's backend Service. The operator checks live route and proxy
observations before advancing. The platform still owns the frontend and the
client-facing hostnames.

[Rollout procedure](guide/rollouts.md) ·
[Full architecture and design](https://github.com/huyz0/opensearch-serverless-operator/tree/main/docs/design)
