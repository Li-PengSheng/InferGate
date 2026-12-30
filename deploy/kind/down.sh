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
if kind get clusters 2>/dev/null | grep -Fxq "${KIND_CLUSTER_NAME}"; then
  kind delete cluster --name "${KIND_CLUSTER_NAME}"
else
  echo "kind cluster ${KIND_CLUSTER_NAME} not found; nothing to delete"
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
