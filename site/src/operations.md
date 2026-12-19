# Operations

Running an instance day to day means reading its status, knowing what the operator does on its own when something fails, and changing the image, the size or the credentials without dropping below a floor. The operator keeps no state of its own beyond the instance's status, so restarting or redeploying it is always safe.

- [Status and conditions](guides/status.md): what each condition and reason means and where to look next.
- [Failure handling](guides/failures.md): lost Pods, frozen nodes, lost zones and store outages, with the test that proves each.
- [Upgrade, scale, rotate and delete](guides/day-two.md): the order for upgrades, rolling back, scaling, Secret rotation and teardown.
- [Protect the data](guides/data-safety.md): the bucket is the only copy; how to bring a deleted instance back onto its data.
- [Monitoring and alerts](guides/monitoring.md): what to scrape and what to alert on.
- [Troubleshooting](guides/troubleshooting.md): from a symptom to its cause and fix.

## Quick commands

```bash
kubectl -n oss-system get oss                       # Ready and its reason
kubectl -n oss-system get oss demo -o yaml           # conditions and per-zone counts
kubectl -n oss-system get pods -l serverless.opensearch.org/instance=demo -L serverless.opensearch.org/role,serverless.opensearch.org/zone,serverless.opensearch.org/revision
kubectl -n oss-system logs deploy/oss-operator --tail=200
kubectl -n oss-system logs <pod>                     # a node's log
```

Back to the [overview](introduction.md).
