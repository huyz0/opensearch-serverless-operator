# Pools, zones and floors

An instance has up to two pools: `ingest`, whose nodes own the write logs, and `search`, whose nodes serve reads and own nothing. A working instance needs both; one alone is accepted for tests. Each pool lists its zones, and each zone is placed, counted and protected on its own.

## A zone

```yaml
search:
  zones:
    - {name: us-east-1a, replicas: 3, minServing: 2}
    - {name: us-east-1b, replicas: 3, minServing: 2}
```

- `name` is the exact `topology.kubernetes.io/zone` value of the Kubernetes nodes the zone's Pods may run on. The Pods get a required node affinity on it, and the node is told its zone with `node.attr.zone`.
- `replicas` is how many node Pods the zone runs, 0 to 1000.
- `minServing` is the zone's floor. The operator removes a Pod only while at least this many others have been Ready for `minReadySeconds`. It cannot exceed `replicas`.

A pool has 1 to 16 zones.

## The floor and the disruption budget

The floor guards two kinds of removal:

- **The operator's own.** Rollouts and scale-down never take a zone below `minServing` settled Pods. A surge Pod counts toward the floor only after it has been Ready for `minReadySeconds`.
- **Everyone else's.** Each pool and zone gets a PodDisruptionBudget with `minAvailable: minServing`, so a node drain or a cluster autoscaler eviction waits too.

`Degraded` is `True` while any zone has fewer ready Pods than its `minServing`.

## Services

| Service | Selects | Ports |
|---|---|---|
| `<name>-ingest` | ingest Pods | `http` 9200, plus the edge listeners |
| `<name>-search` | search Pods | `http` 9200, plus the edge listeners |
| `<name>-transport` | every node Pod, headless, not-ready addresses published | `transport` 9300 |

Either client Service answers any request because the node forwards, but writes belong on ingest and searches on search.

Back to [Architecture](../architecture.md).
