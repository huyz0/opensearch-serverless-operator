# Secure Kind quickstart

Deploy one search Pod and one index Pod, write over HTTPS to the indexing
Service, and retrieve the document through the search Service.

## Gather the inputs

- A disposable Kind cluster with a working `kubectl` context and a real
  `topology.kubernetes.io/zone` label on the eligible node or nodes.
- A manager image and Java runtime image available to the cluster. Use the
  approved Java digest with the Basic Auth bundle. Use Python 3, Docker,
  and the build prerequisites if preparing your own images.
- An exclusive, pre-created S3-compatible test bucket reachable from the
  Pods, its credentials, a CA and a way to issue a leaf, and an in-cluster
  client with `curl`.

[Build and import the manager](https://github.com/huyz0/opensearch-serverless-operator/tree/main/config/operator-dev#install-the-development-operator) ·
[Build the Java runtime with Basic Auth](https://github.com/huyz0/opensearch-serverless-operator/tree/main/runtime#java-entrypoint)

## Install the manager and configure the instance

Run repository commands from the checkout root. In the [secure install
procedure](https://github.com/huyz0/opensearch-serverless-operator/tree/main/config/operator-dev-secure),
follow **Install the manager** for the local overlay or **Package a
versioned development install** for the digest-pinned package. Confirm that
the manager Deployment is available in `operator-development` before
continuing.

Copy the [secure instance manifest](https://github.com/huyz0/opensearch-serverless-operator/blob/main/config/operator-dev-secure/instance.example.yaml)
to `catalog.yaml`. Set the Java image, bucket, region, and actual zone for
both role pools. Add `endpoint` and `pathStyleAccess` to the repository
ConfigMap when required by your object store.

Follow the [credential and certificate procedure](https://github.com/huyz0/opensearch-serverless-operator/tree/main/config/operator-dev-secure#supply-the-repository-credentials-and-certificate).
Create the immutable `runtime-s3` Secret with the S3 keystore and matching
bootstrap password. Dry-run and apply the instance to obtain its UID,
then use the UID to calculate the Pod DNS suffix for the HTTPS certificate.
Include SANs for both stable Service hostnames if the client connects to
them directly. Create the immutable `http-leaf` and `http-roots` Secrets
before waiting for the Pods.

```sh
kubectl apply --dry-run=server -f catalog.yaml
kubectl apply -f catalog.yaml
# Complete certificate issuance and Secret creation here.
kubectl -n operator-development wait --for=condition=Available \
  opensearchserverless/catalog --timeout=5m
kubectl -n operator-development get svc catalog-index catalog-search
```

If the wait expires, start with [instance and endpoint diagnosis](operations.md#read-the-instance-and-operation).
`Available` is a Kubernetes endpoint observation. Exercise both client
paths before considering the quickstart complete.

## Write and search

Run these commands from an authorized client that can reach both Services.
For direct in-cluster access, use `https://catalog-index.operator-development.svc.<cluster-domain>:9200`
and `https://catalog-search.operator-development.svc.<cluster-domain>:9200`
with matching certificate SANs. Set `INDEX_URL` and `SEARCH_URL` to the two base
URLs, `OS_CA` to the trusted CA PEM file, `OS_USER` to the authorized
username, and `SMOKE_INDEX` to an unused test index name. `curl --user`
with only a username prompts for the password.

```sh
curl --fail-with-body --cacert "$OS_CA" --user "$OS_USER" \
  -H 'Content-Type: application/json' -X PUT "$INDEX_URL/$SMOKE_INDEX" \
  --data-binary '{"settings":{"number_of_shards":1}}'
curl --fail-with-body --cacert "$OS_CA" --user "$OS_USER" \
  -H 'Content-Type: application/json' -X PUT \
  "$INDEX_URL/$SMOKE_INDEX/_doc/probe?refresh=true" \
  --data-binary '{"message":"operator routing check"}'
curl --fail-with-body --cacert "$OS_CA" --user "$OS_USER" \
  "$SEARCH_URL/$SMOKE_INDEX/_search?q=_id:probe"
```

Confirm the write response has a successful shard and the search response
contains `probe` with the expected message. An anonymous request to the
same protected endpoint should return HTTP 401.

[Configure capacity](configure.md) ·
[Full first-instance guide](https://github.com/huyz0/opensearch-serverless-operator/blob/main/docs/implementation/first-instance.md)
