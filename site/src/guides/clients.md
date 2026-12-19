# Connect clients

Clients talk to an instance through its two client Services with any OpenSearch client: `<name>-ingest` for writes and `<name>-search` for reads. This page covers which Service to use for what, how to reach them from outside the cluster, and what a client should retry.

## Which Service

Either Service answers any request, because every node forwards to the node that owns the work. The split only decides which pool carries the load:

| Requests | Send to |
|---|---|
| `_bulk`, `_doc`, `_create`, `_update`, `_delete_by_query`, `_update_by_query`, `_reindex` | `<name>-ingest` |
| `_search`, `_msearch`, `_count`, `_pit`, `GET /{index}/_doc/{id}`, `_plugins/_sql`, `_plugins/_ppl` | `<name>-search` |
| Index and cluster administration, `_cat`, `_cluster` | either |

Keep searches off the ingest Service. Search Pods receive the writers' pushes of recent writes, so they see an acknowledged write within about a refresh interval; an ingest Pod does not receive them, so a search through it sees only published segments.

The simplest client setup is two client objects, or two base URLs in one: a writer pointed at the ingest Service and a reader at the search Service. A client that can take only one URL can use the search Service for everything; writes are then forwarded by a search Pod to the writer.

## From outside the cluster

The operator creates `ClusterIP` Services only. To reach them from outside, add your own object in front of each:

- **A load balancer per pool.** A `Service` of type `LoadBalancer` with the same selector as the pool's Service (`serverless.opensearch.org/instance: <name>` and `serverless.opensearch.org/role: ingest` or `search`) and the TLS port. With `edge.tls`, the node terminates TLS, so the load balancer passes TCP through and client certificates still work.
- **An Ingress or Gateway per pool**, one host each, for example `write.search.example.com` and `read.search.example.com`. If the Ingress terminates TLS and forwards to 9200, traffic inside the cluster is clear text, and the node sees the proxy rather than a client certificate.

Do not expose 9200 outside the cluster. With `edge.tls`, set `plainHTTP: PodOnly` so the role Services carry only the TLS port, and `networkPolicy.clients` to name who may connect; see [Security model](../learn/security-model.md). Splitting one host by path and method, as the node's [deployment guide](https://github.com/huyz0/opensearch-serverless/blob/main/docs/deployment.md#two-pools-behind-one-ingress) describes, needs a proxy that can route on the method; standard Ingress cannot.

## Authentication

With `security` on, every request needs credentials. The admin user from the admin Secret works, but give applications their own users or tokens, configured through the security plugin's API or backends; see [Security](../guides/security.md).

## What to retry

Retry these with backoff, as you would on stock OpenSearch:

| Answer | Cause |
|---|---|
| `429` | a memory pool or a queue is full on the node and the request was not applied; or, under `security`, too many failed logins (fix the credentials rather than retry) |
| `503 unavailable_shards_exception` on a write | no ingest node was alive to own the shard, for example while the only ingest Pod restarts |
| `shard_behind_exception` on a search | the shard is still opening, typically just after an index's first write |
| `503` on everything | the bucket is unreachable; Pods stay up and answer again when it returns |
| connection reset during a rollout | a Pod left the Service; drains remove it from the endpoints first, so this should be rare |

A plain write becomes searchable within about a refresh interval. A test or a workflow that must read its own write should pass `refresh=true` on the write rather than sleep.

Back to [Configure an instance](../configure.md).
