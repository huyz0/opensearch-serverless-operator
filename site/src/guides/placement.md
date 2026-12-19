# Resources and placement

Each pool sets its own resources, page cache and placement. All of these are in that pool's revision, so changing one rolls only that pool's Pods. Replica counts and `minReadySeconds` are not in it: changing them adds, removes or paces Pods without replacing the others.

```yaml
spec:
  search:
    zones:
      - {name: us-east-1a, replicas: 4, minServing: 3}
    resources:
      requests: {cpu: "2", memory: 4Gi}
      limits: {memory: 4Gi}
    pageCache: {size: 20Gi}
    minReadySeconds: 30
    nodeSelector: {node.kubernetes.io/instance-type: m7gd.xlarge}
    tolerations:
      - {key: dedicated, operator: Equal, value: search, effect: NoSchedule}
```

## Resources

The pool must request CPU and at least 768Mi of memory; limits alone are not enough. The node's memory budget, `serverless.node.memory_bytes`, is 75% of the memory request, so set the request to what the node may really use.

The edge reserves its buffers from that budget at start, and the node exits if they do not fit. With gRPC and HTTP/3 on default limits, a 1Gi request was too small and 2Gi booted (measured on k3s, provisional). See [Listeners](edge.md#memory).

## Page cache

`pageCache.size` (default 1Gi, at least 1Mi) is the size of the node's disk page-cache tier. By default the tier lives in the Pod's `data` `emptyDir`, whose `sizeLimit` is that size plus 1Gi, plus 640Mi for each plugin. Put the pool on nodes with local disk to give the cache real room, or give it a volume of its own with `pageCache.volume`: a local NVMe class, or a network disk per Pod slot that a replaced Pod reattaches warm. See [Keep page caches across restarts](cache-volumes.md).

## Placement

- Each Pod has a required node affinity on its zone's `topology.kubernetes.io/zone` value.
- `nodeSelector` is added to that affinity.
- `tolerations` are added to the Pod's. The operator adds 60 s `not-ready` and `unreachable` tolerations unless one of yours already matches, so a Pod on a lost node is replaced after a minute.

## minReadySeconds

How long a new Pod must stay Ready before it counts toward the zone's floor and the next replacement starts. The default of 30 s covers the node's slow-start ramp; raise it if new readers need longer to warm. Range 0 to 3600.

Back to [Configure an instance](../configure.md).
