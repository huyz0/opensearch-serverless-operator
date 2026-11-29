# Diagnose and recover

Identify the held operation and the failing capacity, storage, trust, or
traffic boundary before retrying. Keep the remote store and its credentials
available during workload recovery.

## Read the instance and operation

```sh
kubectl -n operator-development get opensearchserverless catalog -o wide
kubectl -n operator-development get opensearchserverlessoperations -o wide
python tools/diagnose_operator.py catalog -n operator-development
```

Pass `--operation <name>` to inspect a named request waiting for the instance
claim. The diagnostic command reads the recorded reason, condition state
age, and next check. A condition's state age measures time in its current
True, False, or Unknown state. Read the latest reason separately.

## Choose the next observation

| Symptom | Check first |
| --- | --- |
| A role has fewer Ready endpoints than its floor | Compare Pods, Service selectors, EndpointSlices, and requested role/AZ placement. Check scheduler events for taints, resources, or a blocked provisioning attempt. |
| Search stays cold | Inspect process-local warm-up results and the available source peers. Check store reachability and distinguish warm-up success from a timeout. |
| An index writer stops taking writes | Check the exact writer Pod and operation condition, then the S3 and successor observations. Retain the journal while eviction outcome or receipt state is uncertain. |
| A promotion or rollback holds | Compare both live destinations with the recorded operation. For weighted rollout, check accepted routes, frontend proxy identity and evidence age. |
| HTTPS stops working | Check the live leaf, hostname, trust chain, and expiration. Follow the supported rotation sequence before changing active trust. |

[Detailed runbook and recovery procedures](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/day-two.md)

## Reattach the remote store

Treat reattachment as an exclusive recovery operation. Stop the original
manager and confirm its workload Pods are gone before starting the new
instance against the same bucket. Recreate the runtime inputs, approve the
new instance, and issue a leaf for the new Pod DNS identity. Verify a new
write and search for acknowledged documents from before recovery.

[Fresh-cluster recovery scope](../support.md#verification-record)
