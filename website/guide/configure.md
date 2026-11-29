# Configure an instance

Use `OpenSearchServerless.spec` for desired capacity and startup inputs.
Use `OpenSearchServerlessOperation` for explicit changes such as promotion
and supported live settings. [API design and examples](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/api-and-resources.md#spec-semantics)

## Size and place each role

Under `spec.pools.search.zones` and `spec.pools.ingest.zones`, set
`replicas`, `minServing` and optional `warmSpare` for each zone.
The operator adds warm spares to the desired Pod count. Check the
recorded Ready counts and the search warm-up evidence before reducing
capacity.

```yaml
spec:
  pools:
    search:
      zones:
        zone-a: {replicas: 1, minServing: 1, warmSpare: 2}
    ingest:
      zones:
        zone-a: {replicas: 1, minServing: 1, warmSpare: 1}
```

Save the sample as `capacity.yaml` and replace `zone-a` with an existing
zone. Preserve your current replica and serving-floor values where needed.
Preview the change against the API server, then inspect the proposed counts.

```sh
kubectl -n operator-development patch opensearchserverless catalog \
  --type=merge --patch-file capacity.yaml --dry-run=server -o json > proposed.json
python tools/preview_operator_change.py capacity catalog -n operator-development \
  --proposed proposed.json
```

Apply the patch after confirming eligible nodes have capacity. Use an
immutable capacity profile when enabling dedicated placement and use
measured allocatable resources and reservations for that node shape.
[Capacity and fit design](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/placement-and-recovery.md#dedicated-node-profiles)

## Set startup inputs

- Set the heap and resource requests per role. Use the startup settings
  catalog for JVM and OpenSearch overrides and count sidecars in Pod fit.
  [Runtime settings](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/runtime-configuration.md)
- Select the existing exclusive bucket through `spec.storage.repositoryRef`.
  The configuration includes the bucket and region. Compatible endpoints
  may also require `endpoint` and `pathStyleAccess`.
  [Repository configuration](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/api-and-resources.md#primary-s3-remote-store)
- Use the secure profile's immutable Secret references for HTTP TLS and
  bootstrap authentication. Use the rotation runbook before replacing a
  leaf or CA. [Certificate and trust procedures](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/development-rollout.md#roll-over-the-http-ca)
- For OCI plugins, supply an approved digest, the roles that use it, and
  any required pull credential reference. Verify the exact Java build and
  plugin combination. [OCI plugin contract](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/design/oci-plugins.md)

## Look up live field descriptions

```sh
kubectl explain opensearchserverless.spec.pools --recursive
kubectl explain opensearchserverless.spec.runtime
kubectl explain opensearchserverless.spec.tls
kubectl explain opensearchserverlessoperation.spec
```
