#!/usr/bin/env bash
# Installs (or upgrades) the Strimzi Cluster Operator into the logiflow namespace.
# The operator watches only its own namespace, so it manages k8s/kafka/*.yaml and nothing else.
#
#   ./scripts/install-strimzi.sh                 # default version and namespace
#   STRIMZI_VERSION=1.3.1 NAMESPACE=logiflow ./scripts/install-strimzi.sh
set -euo pipefail

STRIMZI_VERSION="${STRIMZI_VERSION:-1.3.1}"
NAMESPACE="${NAMESPACE:-logiflow}"
URL="https://github.com/strimzi/strimzi-kafka-operator/releases/download/${STRIMZI_VERSION}/strimzi-cluster-operator-${STRIMZI_VERSION}.yaml"

kubectl get namespace "$NAMESPACE" >/dev/null # fail early: apply k8s/namespace.yaml first

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

echo "Downloading Strimzi ${STRIMZI_VERSION} operator manifest..."
curl -fsSL "$URL" -o "$tmp/strimzi.yaml"

# The release file ships with a placeholder namespace on the operator's Deployment, ServiceAccount
# and RoleBinding subjects. Point every one of them at ours.
sed -E -i "s/^([[:space:]]*)namespace: .+$/\1namespace: ${NAMESPACE}/" "$tmp/strimzi.yaml"
echo "namespace values in the manifest after rewrite (expect only '${NAMESPACE}'):"
grep -E '^[[:space:]]*namespace: ' "$tmp/strimzi.yaml" | sed -E 's/^[[:space:]]+//' | sort | uniq -c

# Server-side apply: Strimzi's CRDs are too large for client-side apply's annotation,
# and it is idempotent, so re-running this script upgrades in place.
kubectl apply --server-side --force-conflicts -f "$tmp/strimzi.yaml"

kubectl -n "$NAMESPACE" rollout status deployment/strimzi-cluster-operator --timeout=300s
echo "Strimzi ${STRIMZI_VERSION} operator is running in namespace ${NAMESPACE}."
