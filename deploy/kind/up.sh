#!/usr/bin/env bash
# 重建 InferGate F1 独立 kind 集群、构建并加载镜像、应用固定清单。
# 只操作专用集群 infergate-f1，并使用独立 kubeconfig；不修改用户已有集群或默认 kubeconfig。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/versions.env"
export KUBECONFIG="${KIND_KUBECONFIG}"

for cmd in docker kind kubectl; do
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "missing required command: ${cmd}" >&2
    exit 1
  fi
done

kind_version="$(kind version | awk '{print $2}')"
if [[ "${kind_version}" != "${KIND_VERSION}" ]]; then
  echo "kind version ${kind_version} does not match pinned ${KIND_VERSION}" >&2
  exit 1
fi
kubectl_version="$(kubectl version --client | awk '/Client Version:/ {print $3; exit}')"
if [[ "${kubectl_version}" != "${KUBECTL_VERSION}" ]]; then
  echo "kubectl version ${kubectl_version} does not match pinned ${KUBECTL_VERSION}" >&2
  exit 1
fi

if ! clusters="$(kind get clusters)"; then
  echo "failed to query kind clusters; refusing to build or create cluster" >&2
  exit 1
fi
if grep -Fxq "${KIND_CLUSTER_NAME}" <<<"${clusters}"; then
  echo "kind cluster ${KIND_CLUSTER_NAME} already exists; refusing to modify it" >&2
  exit 1
fi

mkdir -p "$(dirname "${KIND_KUBECONFIG}")"
echo "Docker context: $(docker context show 2>/dev/null || echo unknown)"
echo "Building ${APP_IMAGE} with pinned Dockerfile toolchain"
docker build -t "${APP_IMAGE}" -f "${REPO_ROOT}/Dockerfile" "${REPO_ROOT}"

echo "Creating kind cluster ${KIND_CLUSTER_NAME} with ${KIND_NODE_IMAGE}"
kind create cluster --name "${KIND_CLUSTER_NAME}" --image "${KIND_NODE_IMAGE}" --config "${SCRIPT_DIR}/kind-config.yaml"
kind load docker-image --name "${KIND_CLUSTER_NAME}" "${APP_IMAGE}"

KCTL=(kubectl --kubeconfig "${KIND_KUBECONFIG}" --context "${KIND_CONTEXT}")
"${KCTL[@]}" apply -f "${SCRIPT_DIR}/manifests/00-namespace.yaml"
"${KCTL[@]}" apply -f "${SCRIPT_DIR}/manifests/10-rbac.yaml"
"${KCTL[@]}" apply -f "${SCRIPT_DIR}/manifests/15-secret.yaml"
"${KCTL[@]}" apply -f "${SCRIPT_DIR}/manifests/20-worker.yaml"
"${KCTL[@]}" rollout status deployment/mock-llm-worker -n "${K8S_NAMESPACE}" --timeout=180s
"${KCTL[@]}" apply -f "${SCRIPT_DIR}/manifests/30-gateway.yaml"
"${KCTL[@]}" rollout status deployment/infergate-gateway -n "${K8S_NAMESPACE}" --timeout=180s

echo
echo "F1 cluster ready. Gateway is ClusterIP-only; run:"
echo "  export KUBECONFIG=${KIND_KUBECONFIG}"
echo "  kubectl --context ${KIND_CONTEXT} -n ${K8S_NAMESPACE} port-forward svc/infergate-gateway 18080:8080"
echo "then POST to http://127.0.0.1:18080/v1/chat/completions with the synthetic API key in manifests/15-secret.yaml."
