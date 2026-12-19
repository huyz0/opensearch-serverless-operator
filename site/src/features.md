# Features

Each row is one thing the operator manages, the field that turns it on, and the page that explains it. Everything the node itself does (shard ownership, takeover, fencing, the slow-start ramp) needs no operator step and is not listed.

| Feature | What you get | Spec | Rolls Pods when changed |
|---|---|---|---|
| **Pools per zone** | Separate ingest and search pools, each zone with its own replica count, serving floor and disruption budget, and hard zone affinity. [Pools, zones and floors](learn/pools-and-zones.md) | `ingest`, `search` | scale only |
| **Drained rollouts** | A new revision replaces writers one at a time, then every search zone side by side, each Pod drained before it goes. [Revisions and rollouts](learn/rollouts.md) | any change to node config | yes |
| **Node settings as a file** | `opensearch.yml` rendered per pool and revision, secrets passed as environment references, keys the operator owns refused at admission. [Node and cluster settings](guides/settings.md) | `nodeSettings`, `secretSettings`, `files` | yes |
| **Persisted cluster settings** | Operational knobs sent with `PUT _cluster/settings` only when they change; a removed key is reset. [Node and cluster settings](guides/settings.md#cluster-settings) | `clusterSettings` | no |
| **Security plugin** | The node's native security plugin with an admin user from an immutable Secret; probes and drain authenticate. [Security](guides/security.md) | `security` | yes |
| **HTTPS, h2c, gRPC and HTTP/3** | Extra listeners on their own ports, exposed on the pool Services, with optional client certificates. [Listeners](guides/edge.md) | `edge` | yes |
| **Kubernetes membership** | Nodes discover each other through EndpointSlices of a headless Service. [Kubernetes membership](guides/membership.md) | `membership: kubernetes` | once, after the first boot |
| **Native plugins** | Libraries copied from digest-pinned images by init containers; the node checks each before loading. [Plugins](guides/plugins.md) | `plugins`, `pluginPolicy` | yes |
| **Page cache tier** | A disk tier per Pod sized by `pageCache.size`, on the Pod's bounded data volume, a local NVMe class, or a network disk per slot kept across restarts. [Keep page caches across restarts](guides/cache-volumes.md) | `pageCache` | yes |
| **Status that says why** | Conditions name the step a rollout waits on and quote a crashing node's own refusal. [Status and conditions](guides/status.md) | none | no |
| **Failure recovery** | Silent nodes restarted, lost nodes' Pods replaced after a minute, dead zones skipped while the rest roll. [Failure handling](guides/failures.md) | none | no |
| **Data adoption** | A new instance runs on a deleted one's data by naming its prefix; it waits while another instance in the namespace, or a deleted one's stopping Pods, may still write there. [Protect the data](guides/data-safety.md#bring-a-deleted-instance-back) | `store.s3.prefix` | no |
| **Network policy** | One NetworkPolicy per instance locking transport to its Pods and, optionally, client ports to named clients; plain HTTP can be taken off the Services. [Security model](learn/security-model.md#recommended-networkpolicy) | `networkPolicy`, `edge.tls.plainHTTP` | no |
| **Prometheus scraping** | Every node Pod is annotated for scraping `/_prometheus/metrics` on port 9200. | none | no |

## Store

One existing S3-compatible bucket with an immutable credentials Secret. Each instance keeps everything under `<instance-uid>/`, so instances can share a bucket. Deleting an instance never touches the bucket. See [Store and credentials](guides/store.md).

Back to [Get started](get-started.md).
