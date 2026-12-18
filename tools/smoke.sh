#!/usr/bin/env bash
# Boot the operator and one Rust instance on the current kubectl context, then
# write a document and find it with a search. The cluster, the images and the
# bucket come from the caller (.github/workflows/smoke.yaml sets them up on
# kind with RustFS); this script only installs and checks.
#
# Required environment:
#   OPERATOR_IMAGE  operator image by digest (repo@sha256:...)
#   NODE_IMAGE      oss-node image by digest, built from runtime/Dockerfile.rust
#   S3_ENDPOINT     the S3 endpoint as Pods reach it
#   S3_BUCKET       an existing bucket the instance may own
#   S3_ACCESS_KEY, S3_SECRET_KEY
# Optional:
#   SMOKE_NAME      instance name (default smoke)
#   SMOKE_TIMEOUT   seconds to wait for Ready (default 900)
#   SMOKE_PORT      local port for the port-forward (default 19200)
set -Eeuo pipefail

: "${OPERATOR_IMAGE:?}" "${NODE_IMAGE:?}" "${S3_ENDPOINT:?}" "${S3_BUCKET:?}"
: "${S3_ACCESS_KEY:?}" "${S3_SECRET_KEY:?}"
name=${SMOKE_NAME:-smoke}
timeout=${SMOKE_TIMEOUT:-900}
port=${SMOKE_PORT:-19200}
ns=oss-system
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
forwards=()

cleanup() {
  for pid in "${forwards[@]}"; do kill "$pid" 2>/dev/null || true; done
  rm -rf "$work"
}

diagnose() {
  echo "::group::diagnostics"
  kubectl -n "$ns" get oss,pods,svc -o wide || true
  kubectl -n "$ns" get oss "$name" -o yaml || true
  kubectl -n "$ns" describe pods || true
  kubectl -n "$ns" get events --sort-by=.lastTimestamp || true
  kubectl -n "$ns" logs deploy/oss-operator --tail=200 || true
  for log in "$work"/forward-*.log; do
    [ -f "$log" ] && { echo "--- $log"; cat "$log"; }
  done
  for pod in $(kubectl -n "$ns" get pods -l "serverless.opensearch.org/instance=$name" -o name 2>/dev/null); do
    echo "--- $pod"
    kubectl -n "$ns" logs "$pod" --all-containers --tail=100 || true
    kubectl -n "$ns" logs "$pod" --all-containers --previous --tail=100 2>/dev/null || true
  done
  echo "::endgroup::"
}

fail() {
  echo "smoke: $*" >&2
  diagnose
  exit 1
}

trap cleanup EXIT
# A command that fails outside fail() still prints the diagnostics.
trap 'echo "smoke: line $LINENO failed" >&2; diagnose' ERR

step() { echo "smoke: $*"; }

step "install the CRD and the operator"
kubectl apply --server-side -f "$root/config/generated-v1alpha2/"
kubectl wait --for=condition=Established --timeout=60s crd/opensearchserverlesses.serverless.opensearch.org
kubectl kustomize "$root/config/rust" >"$work/operator.yaml"
grep -q 'image: oss-operator:dev$' "$work/operator.yaml" || fail "config/rust no longer names image oss-operator:dev"
sed "s#image: oss-operator:dev\$#image: $OPERATOR_IMAGE#" "$work/operator.yaml" | kubectl apply -f -
kubectl -n "$ns" rollout status deploy/oss-operator --timeout=180s || fail "the operator did not become ready"

step "create the Secrets"
# Both Secrets are immutable, and each run makes them under new names: the
# kubelet caches an immutable Secret while a Pod on the node still uses it, so
# one recreated under the same name can reach new Pods with the earlier run's
# data. An earlier run's instance and Secrets go first.
kubectl -n "$ns" delete oss "$name" --ignore-not-found --wait --timeout=300s
kubectl -n "$ns" delete secret -l "serverless.opensearch.org/smoke=$name" --ignore-not-found
run=$(date +%s)
s3_secret=$name-s3-$run
admin_secret=$name-admin-$run
admin_password=$(head -c 18 /dev/urandom | base64 | tr -d '/+=')
if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::add-mask::$admin_password"; fi
admin_hash=$(printf '%s\n' "$admin_password" | (cd "$root" && go run ./cmd/bcrypt-hash))
# create, not apply: apply would copy the values into an annotation.
kubectl -n "$ns" create -f - <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: $s3_secret
  labels: {serverless.opensearch.org/smoke: $name}
immutable: true
stringData:
  access-key-id: "$S3_ACCESS_KEY"
  secret-access-key: "$S3_SECRET_KEY"
---
apiVersion: v1
kind: Secret
metadata:
  name: $admin_secret
  labels: {serverless.opensearch.org/smoke: $name}
immutable: true
stringData:
  username: admin
  password: "$admin_password"
  password-hash: "$admin_hash"
EOF

step "apply instance $name"
kubectl -n "$ns" apply -f - <<EOF
apiVersion: serverless.opensearch.org/v1alpha2
kind: OpenSearchServerless
metadata: {name: $name}
spec:
  image: $NODE_IMAGE
  store:
    s3:
      bucket: $S3_BUCKET
      region: us-east-1
      endpoint: $S3_ENDPOINT
      credentialsSecretRef: {name: $s3_secret}
  security:
    adminSecretRef: {name: $admin_secret}
  ingest:
    zones: [{name: zone-a, replicas: 1, minServing: 0}]
    resources: {requests: {cpu: 100m, memory: 1Gi}, limits: {memory: 2Gi}}
  search:
    zones: [{name: zone-a, replicas: 1, minServing: 0}]
    resources: {requests: {cpu: 100m, memory: 1Gi}, limits: {memory: 2Gi}}
EOF

step "wait up to ${timeout}s for Ready"
kubectl -n "$ns" wait "oss/$name" --for=condition=Ready --timeout="${timeout}s" ||
  fail "instance $name is not Ready"

step "write through the ingest Service and search through the search Service"
# port_forward SERVICE PORT starts a port-forward and waits until the node
# behind it answers.
port_forward() {
  kubectl -n "$ns" port-forward "svc/$1" "$2:9200" >"$work/forward-$1.log" 2>&1 &
  forwards+=("$!")
  for _ in $(seq 30); do
    if curl --noproxy '*' --silent --max-time 5 --output /dev/null "http://127.0.0.1:$2/"; then
      return 0
    fi
    sleep 1
  done
  fail "the port-forward to $1 never answered"
}
ingest_port=$port
search_port=$((port + 1))
port_forward "$name-ingest" "$ingest_port"
port_forward "$name-search" "$search_port"
auth="admin:$admin_password"
curl_node() { curl --noproxy '*' --silent --show-error --max-time 30 --user "$auth" "$@"; }

code=$(curl --noproxy '*' --silent --max-time 10 --output /dev/null --write-out '%{http_code}' \
  "http://127.0.0.1:$search_port/" || true)
[ "$code" = 401 ] || fail "a request without credentials got $code, want 401"

# A new index each run, so a rerun on the same bucket also creates its document.
index=smoke-$run
code=$(curl_node --output "$work/write.json" --write-out '%{http_code}' \
  -X PUT -H 'Content-Type: application/json' \
  "http://127.0.0.1:$ingest_port/$index/_doc/1?refresh=wait_for" -d '{"title":"operator smoke"}' || true)
[ "$code" = 201 ] || fail "the write got $code: $(cat "$work/write.json" 2>/dev/null)"

# The search node may see the refreshed segment a moment after the writer.
found=
for _ in $(seq 30); do
  if curl_node --fail --output "$work/search.json" \
    "http://127.0.0.1:$search_port/$index/_search?q=title:smoke" 2>/dev/null &&
    jq -e '.hits.hits[] | select(._id == "1")' "$work/search.json" >/dev/null; then
    found=yes
    break
  fi
  sleep 1
done
[ -n "$found" ] || fail "the search never found the document: $(cat "$work/search.json" 2>/dev/null)"

step "passed: instance $name is Ready, refused an anonymous request, took a write through ingest and found it through search"
