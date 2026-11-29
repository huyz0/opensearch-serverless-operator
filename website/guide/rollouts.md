# Promote and roll back

Use this procedure with the development BlueGreen profile enabled. Start
with a compatible, approved runtime and enough capacity for both fleets.
The [rollout runbook](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/development-rollout.md)
covers enabling the profile and installing the platform evidence publisher.

## Stage a candidate

Configure `spec.rollout.strategy: BlueGreen` and a named candidate.
Set `maxPreviewReplicas` to cover both roles and all selected zones.
Set a rollback window and retain the source fleet until you have verified
the candidate's traffic and data.

Inspect the candidate and both stable selectors before writing a promotion
request. The preview command is read-only.

```sh
python tools/preview_operator_change.py promote catalog -n operator-development
kubectl -n operator-development get opensearchserverless catalog \
  -o jsonpath='{.metadata.uid}'
```

## Promote and verify

Copy the [promotion example](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/contracts/fixtures/operation-promote.yaml).
Use the live instance UID, the candidate name in `targetFleet`, and the
current serving values in `expectedServingFleetByRole`. The role keys
are `search` and `ingest`. Apply the manifest and publish the required
operation-specific signed evidence using the rollout runbook.

```sh
kubectl apply --dry-run=server -f promote.yaml
kubectl apply -f promote.yaml
kubectl -n operator-development get opensearchserverlessoperations -o wide -w
```

When the operation reports success, check both routes with the authenticated
[write and search check](quickstart.md#write-and-search). If the operation
holds, read its conditions and live role endpoints before submitting a new
request. The preview may be older than the observations used by reconciliation.

## Roll back within the retention window

Run the preview command with `rollback` and check that the retained
target is still qualified. Create a new operation with `action: Rollback`,
the retained `targetFleet`, the live instance UID, and the two current
selector values. Follow the runbook for a superseding operation or a partial
cutover. Recheck both routes and confirm search can read a write acknowledged
after the original promotion.

For weighted traffic, use the [Envoy procedure](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/development-rollout.md#enable-weighted-bluegreen-execution).
It uses HTTPRoute weights, per-fleet backend Services, and signed observations
from the live frontend proxies.

## Upgrade or roll back the manager

Use the [signed package procedure](https://github.com/huyz0/opensearch-serverless-operator/tree/main/config/operator-dev-secure#package-a-versioned-development-install)
for a manager image-only change. Verify the desired package against the
installed package, capture a live baseline, and apply the desired manager
manifest. Check the new lease holder and preserved Java Pod and Service
identities, then write and search again. Repeat those checks after rollback.
Changes to the Java image or CRD compatibility require separate evidence.
