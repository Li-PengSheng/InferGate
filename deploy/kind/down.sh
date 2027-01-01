#!/usr/bin/env bash
# 仅清理本项目创建的 kind 集群 infergate-f1、专用 kubeconfig 与本任务构建的本地 app 镜像。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/versions.env"

if ! command -v kind >/dev/null 2>&1; then
  echo "missing required command: kind" >&2
  exit 1
fi

export KUBECONFIG="${KIND_KUBECONFIG}"
if ! clusters="$(kind get clusters)"; then
  echo "failed to query kind clusters; refusing to delete cluster, kubeconfig, or image" >&2
  exit 1
fi
if grep -Fxq "${KIND_CLUSTER_NAME}" <<<"${clusters}"; then
  # 只删除由 up.sh 创建的集群：必须存在专用 kubeconfig，且其中包含本项目 context。
  # 若用户已有同名集群但没有这两个标记，拒绝删除，避免误删用户集群。
  if ! command -v kubectl >/dev/null 2>&1; then
    echo "missing required command: kubectl" >&2
    exit 1
  fi
  if [[ ! -f "${KIND_KUBECONFIG}" ]]; then
    echo "dedicated kubeconfig ${KIND_KUBECONFIG} not found; refusing to delete cluster ${KIND_CLUSTER_NAME}" >&2
    exit 1
  fi
  if ! kubectl --kubeconfig "${KIND_KUBECONFIG}" config get-contexts "${KIND_CONTEXT}" >/dev/null 2>&1; then
    echo "context ${KIND_CONTEXT} not found in ${KIND_KUBECONFIG}; refusing to delete cluster ${KIND_CLUSTER_NAME}" >&2
    exit 1
  fi
  kind delete cluster --name "${KIND_CLUSTER_NAME}"
else
  echo "kind cluster ${KIND_CLUSTER_NAME} not found; nothing to delete"
  exit 0
fi

if [[ "${KIND_KUBECONFIG}" == "${HOME}/.kube/infergate-f1.kubeconfig" && -f "${KIND_KUBECONFIG}" ]]; then
  rm -f -- "${KIND_KUBECONFIG}"
  echo "removed dedicated kubeconfig ${KIND_KUBECONFIG}"
fi

if command -v docker >/dev/null 2>&1 && docker image inspect "${APP_IMAGE}" >/dev/null 2>&1; then
  docker image rm "${APP_IMAGE}" >/dev/null
  echo "removed local app image ${APP_IMAGE}"
fi

echo "F1 cluster cleanup complete; verification data outside the repository is intentionally preserved."
