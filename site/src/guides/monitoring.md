# Monitoring and alerts

There are three things to watch: the instance's status (is the operator done, and is any zone below its floor), the node metrics (is the node overloaded, and what is it costing in bucket requests), and the operator itself. This page lists where each comes from and suggests alerts to start with.

## The instance status

The conditions on the `OpenSearchServerless` object are the first signal; [Status and conditions](status.md) explains each reason. Export them with kube-state-metrics' custom resource state configuration. The instance's `Warning` events cover only `InvalidSpec`, `CredentialsUnavailable`, `BelowFloor` (a zone that had been at its floor dropping below it) and `ApplyFailed`, each recorded when the reason changes; a stuck rollout or a crash loop shows only in the conditions, so alert on those.

| Alert | Condition | Why |
|---|---|---|
| Zone below its floor | `Degraded=True` for 5 minutes | fewer Pods are serving than you said must |
| Not ready | `Ready=False` for longer than your slowest rollout | a rollout is stuck, or the spec or a Secret is wrong; the reason says which |
| Settings not applied | `ClusterSettingsApplied=False` for 10 minutes | the PUT keeps failing; the running nodes keep their old settings |
| Restarts | node container restarts increasing | liveness kills (a frozen node) or crashes; the status quotes a crashing node's refusal |

## Node metrics

Every node Pod serves Prometheus text at `GET /_prometheus/metrics` on 9200 and carries the `prometheus.io/scrape`, `prometheus.io/port` and `prometheus.io/path` annotations. With `networkPolicy` set, list the scraper under `networkPolicy.metrics`, or it is cut off whenever `clients` is narrowed or `plainHTTP` is `PodOnly`.

With `security` on, that route needs a user with `all_access`, so a scraper that follows the annotations alone collects 401s. Give the scrape job Basic credentials (a dedicated user is better than the admin), and scrape over the pod network, not through a Service, so every Pod is counted.

Metrics worth a dashboard, from the node's own output:

| Metric | What it tells you |
|---|---|
| `oss_http_requests_total`, `oss_http_request_failures_total`, `oss_http_request_duration_seconds` | request rate, errors and latency per node |
| `oss_memory_pool_in_use_bytes`, `oss_memory_pool_limit_bytes` | each memory pool's use against its limit; a pool near its limit answers 429 |
| `oss_search_queue_refused_total`, `oss_search_queue_running`, `oss_search_queue_parked` | search admission, only when the search queue is on (`serverless.search.queue.size` above 0, off by default, read at node start): refusals mean the search pool is too small |
| `oss_s3_requests_total{op}`, `oss_s3_bytes_total`, `oss_s3_cost_units_total` | bucket requests by kind, bytes and their cost; this is the bill |
| `oss_request_store_reads_total` | reads from the bucket made on the request path: cold shards and cache misses |
| `oss_process_resident_memory_bytes`, `oss_process_cpu_seconds_total` | process memory and CPU |

The node also serves `_nodes/stats`, `_cat` and Query Insights (`/_insights/top_queries`), and `profile: true` on a search reports where its time went across nodes and the bucket.

Suggested node alerts:

- search latency (`oss_http_request_duration_seconds`) or CPU high on the search pool, or, with the search queue on, a sustained rate of `oss_search_queue_refused_total`: add search Pods;
- a memory pool above 90% of its limit for 10 minutes: raise the pool's memory request;
- a jump in `oss_s3_cost_units_total` with no matching change in traffic: something is making requests it did not before.

## Logs

Node logs are structured, with trace, tenant, node and shard fields. Read a node's with `kubectl logs <pod>`, and the previous run's with `--previous` after a crash. The operator logs to its own Deployment: `kubectl -n oss-system logs deploy/oss-operator`.

## The operator

The operator's `/healthz` and `/readyz` are on `:8081`. Its controller-runtime metrics are off by default; start it with `--metrics-bind-address=:8080` to serve reconcile counts, durations and errors for Prometheus. See [Operator flags and permissions](../reference/operator.md).

Back to [Operations](../operations.md).
