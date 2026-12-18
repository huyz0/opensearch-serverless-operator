# Probes, drain and Pod shape

Every node Pod has the same shape: one `oss-node` container, the rendered file mounted read-only, writable paths on `emptyDir` volumes (a bounded `data` volume and an unbounded `/tmp`), and the `oss-rust-drain` helper from the node image for probes and the preStop drain. This page lists what the operator sets so you can read a Pod spec and know why each part is there.

## Probes

| Probe | How | Timing |
|---|---|---|
| Readiness | `GET /_serverless/ready` on 9200; with `security`, `oss-rust-drain ready` with the admin credentials from the Pod environment | every 5 s, 2 failures |
| Startup | `oss-rust-drain live`, which passes on any HTTP answer, 503 included | every 5 s, 120 failures (10 minutes to boot) |
| Liveness | `oss-rust-drain live` | every 10 s, 12 failures (2 minutes of silence) |

Liveness passes on any answer, so a store outage, where every node answers 503, never restarts the fleet. A node killed for silence gets a 10 s grace rather than the drain grace, because a silent node cannot drain.

## Drain

The preStop hook runs `oss-rust-drain`, which posts `/_serverless/drain` (with credentials when security is on). The node answers after it has handed off, by default after two thirds of the 60 s lease TTL. The Pod's termination grace period is 120 s. The helper refuses an unknown command without making a request, so a mistyped probe can never drain a node.

## Memory, disk and identity

- `serverless.node.memory_bytes` is 75% of the pool's memory request.
- The page cache is a directory in the `data` `emptyDir`, sized by `pageCache.size` (1Gi by default). The volume's limit is that plus 1Gi, plus 640Mi per plugin for the node's private library copies.
- Pods run as UID and GID 10001, non-root, with a read-only root filesystem, no privilege escalation, all capabilities dropped and the runtime default seccomp profile.
- `node.name` is the Pod name and the advertise address is the Pod IP with port 9300, passed with `-E` so the file is the same for every Pod of a pool and revision.
- No service account token is mounted unless `membership: kubernetes` needs one.

## Lost Kubernetes nodes

The operator adds `not-ready` and `unreachable` tolerations of 60 s, unless a pool toleration already matches those taints. A node holds nothing but caches, so a Pod on a node that stops reporting is evicted and replaced after a minute rather than the default five.

## Metrics

Each node Pod carries `prometheus.io/scrape`, `prometheus.io/port: "9200"` and `prometheus.io/path: /_prometheus/metrics` annotations.

Back to [Architecture](../architecture.md).
