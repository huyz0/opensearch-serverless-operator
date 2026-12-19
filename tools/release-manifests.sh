#!/usr/bin/env bash
# Render a release's install files from the repository and two image digests:
#   install.yaml           the CRD, then the operator's namespace, RBAC and
#                          Deployment from config/rust, its image set
#   instance.example.yaml  config/rust/instance.example.yaml with the node
#                          image set
# Usage: tools/release-manifests.sh OPERATOR_IMAGE NODE_IMAGE OUTDIR
# Both images are repo@sha256:<64 hex>. Needs kubectl for kustomize.
set -Eeuo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: $0 OPERATOR_IMAGE NODE_IMAGE OUTDIR" >&2
  exit 2
fi
operator=$1 node=$2 out=$3
digest='^[^[:space:]@]+@sha256:[a-f0-9]{64}$'
for image in "$operator" "$node"; do
  [[ $image =~ $digest ]] || { echo "release-manifests: $image is not pinned by digest" >&2; exit 2; }
done
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$out"

rendered=$(kubectl kustomize "$root/config/rust")
placeholder='image: oss-operator:dev'
[ "$(grep -c "$placeholder\$" <<<"$rendered")" = 1 ] ||
  { echo "release-manifests: config/rust must name $placeholder exactly once" >&2; exit 1; }
{
  echo "# OpenSearch Serverless operator: CRD, namespace, RBAC and Deployment."
  echo "# Operator image: $operator"
  echo "# Node image for spec.image: $node"
  cat "$root"/config/generated-v1alpha2/*.yaml
  echo "---"
  echo "${rendered/"$placeholder"/"image: $operator"}"
} >"$out/install.yaml"

example=$root/config/rust/instance.example.yaml
node_line='^  image: registry.example/oss-node@sha256:0\{64\}$'
[ "$(grep -c "$node_line" "$example")" = 1 ] ||
  { echo "release-manifests: instance.example.yaml must hold the placeholder node image once" >&2; exit 1; }
sed "s#$node_line#  image: $node#" "$example" >"$out/instance.example.yaml"

if grep -q 'oss-operator:dev\|registry.example' "$out/install.yaml" "$out/instance.example.yaml"; then
  echo "release-manifests: a placeholder image is left" >&2
  exit 1
fi
