#!/usr/bin/env bash
# 卸载 F2 监控 Helm releases 与 Worker ServiceMonitor，并删除本任务标记的 monitoring namespace。
# 不删除 cluster-scoped CRD（删除专用集群时一并清理），也不自动删除应用 namespace 中的 HPA。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/versions.env"
# shellcheck disable=SC1091
source "${REPO_ROOT}/deploy/monitoring/versions.env"
export KUBECONFIG="${KIND_KUBECONFIG}"

KCTL=(kubectl --kubeconfig "${KIND_KUBECONFIG}" --context "${KIND_CONTEXT}")
HELM=(helm --kubeconfig "${KIND_KUBECONFIG}" --kube-context "${KIND_CONTEXT}")

for cmd in helm kubectl; do
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "missing required command: ${cmd}" >&2
    exit 1
  fi
done

if [[ ! -f "${KIND_KUBECONFIG}" ]]; then
  echo "dedicated kubeconfig ${KIND_KUBECONFIG} not found" >&2
  exit 1
fi
if ! kubectl --kubeconfig "${KIND_KUBECONFIG}" config get-contexts "${KIND_CONTEXT}" >/dev/null 2>&1; then
  echo "context ${KIND_CONTEXT} not found in ${KIND_KUBECONFIG}" >&2
  exit 1
fi

if "${KCTL[@]}" -n "${K8S_NAMESPACE}" get hpa mock-llm-worker >/dev/null 2>&1; then
  echo "note: HPA ${K8S_NAMESPACE}/mock-llm-worker still exists; remove it independently if scaling should be manual." >&2
fi

diagnose() {
  local rc=$?
  echo "monitoring-down failed (exit ${rc}); remaining monitoring state:" >&2
  "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get prometheus,deploy,statefulset,pods -o wide >&2 || true
  "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get events --sort-by=.lastTimestamp >&2 | tail -n 20 || true
  "${HELM[@]}" list -n "${MONITORING_NAMESPACE}" >&2 || true
  exit "${rc}"
}
trap diagnose ERR

echo "Deleting Worker ServiceMonitor if present"
"${KCTL[@]}" delete -f "${REPO_ROOT}/deploy/monitoring/manifests/10-worker-servicemonitor.yaml" --ignore-not-found

echo "Uninstalling prometheus-adapter"
"${HELM[@]}" uninstall "${PROMETHEUS_ADAPTER_RELEASE}" --namespace "${MONITORING_NAMESPACE}" --ignore-not-found --wait --timeout 5m

# Prometheus CR 的 status-cleanup finalizer 由 Operator 移除；必须先删 CR 再卸载 Operator，
# 否则 Helm 同时删除 Operator 与 CR 会留下无法清理的 finalizer，导致卸载超时。
# Operator 已在失败重跑中缺失时，清空该 CR 的 finalizer 后继续清理。
prometheus_cr="${KUBE_PROMETHEUS_STACK_FULLNAME}-prometheus"
operator_deployment="${KUBE_PROMETHEUS_STACK_FULLNAME}-operator"
echo "Deleting Prometheus CR ${prometheus_cr} before removing its Operator"
if "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get prometheus "${prometheus_cr}" >/dev/null 2>&1; then
  if "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get deployment "${operator_deployment}" >/dev/null 2>&1; then
    "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" delete prometheus "${prometheus_cr}" --wait=true --timeout=180s
  else
    echo "operator ${operator_deployment} absent; clearing finalizers of ${prometheus_cr}" >&2
    "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" patch prometheus "${prometheus_cr}" --type=merge -p '{"metadata":{"finalizers":[]}}'
    "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" delete prometheus "${prometheus_cr}" --ignore-not-found --timeout=60s
  fi
fi

echo "Uninstalling kube-prometheus-stack"
"${HELM[@]}" uninstall "${KUBE_PROMETHEUS_STACK_RELEASE}" --namespace "${MONITORING_NAMESPACE}" --ignore-not-found --wait --timeout 5m

namespace_label="$("${KCTL[@]}" get namespace "${MONITORING_NAMESPACE}" -o jsonpath='{.metadata.labels.infergate\.io/monitoring}' 2>/dev/null || true)"
if [[ "${namespace_label}" == "f2" ]]; then
  echo "Deleting namespace ${MONITORING_NAMESPACE}"
  "${KCTL[@]}" delete namespace "${MONITORING_NAMESPACE}" --timeout=300s
else
  echo "namespace ${MONITORING_NAMESPACE} is absent or not labeled infergate.io/monitoring=f2; leaving it untouched" >&2
fi

trap - ERR
echo "F2 monitoring cleanup complete; cluster-scoped prometheus-operator CRDs remain until deploy/kind/down.sh deletes the dedicated cluster."
