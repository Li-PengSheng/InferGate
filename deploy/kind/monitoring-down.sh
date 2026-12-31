#!/usr/bin/env bash
# 卸载 F2 监控 Helm releases 与 Worker ServiceMonitor，并在归属验证通过后删除本任务标记的 monitoring namespace。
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

# namespace 是监控资源的所有权边界：任何删除前先验证标签。不存在说明没有本任务的监控资源；
# 查询失败或非 F2 所有时拒绝继续，避免卸载或删除用户已有 namespace 中的资源。
if ! namespace_state="$("${KCTL[@]}" get namespace "${MONITORING_NAMESPACE}" -o jsonpath='{.metadata.name}{"|"}{.metadata.labels.infergate\.io/monitoring}' --ignore-not-found)"; then
  echo "failed to query namespace ${MONITORING_NAMESPACE}; refusing to uninstall or delete anything" >&2
  exit 1
fi
if [[ -z "${namespace_state}" ]]; then
  echo "namespace ${MONITORING_NAMESPACE} not found; nothing to clean up"
  echo "F2 monitoring cleanup complete; cluster-scoped prometheus-operator CRDs remain until deploy/kind/down.sh deletes the dedicated cluster."
  exit 0
fi
if [[ "${namespace_state#*|}" != "f2" ]]; then
  echo "namespace ${MONITORING_NAMESPACE} exists but is not owned by InferGate F2 (infergate.io/monitoring != f2); refusing to uninstall or delete anything" >&2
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
# 不自动清空 finalizers：Operator 缺失/查询异常或 CR 删除超时时输出诊断并非零退出，由维护者确认后处理。
prometheus_cr="${KUBE_PROMETHEUS_STACK_FULLNAME}-prometheus"
operator_deployment="${KUBE_PROMETHEUS_STACK_FULLNAME}-operator"
echo "Deleting Prometheus CR ${prometheus_cr} before removing its Operator"
if ! prometheus_cr_ref="$("${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get prometheus "${prometheus_cr}" -o name --ignore-not-found)"; then
  echo "failed to query Prometheus CR ${MONITORING_NAMESPACE}/${prometheus_cr}; refusing to continue cleanup" >&2
  exit 1
fi
if [[ -n "${prometheus_cr_ref}" ]]; then
  if ! operator_ref="$("${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get deployment "${operator_deployment}" -o name --ignore-not-found)"; then
    echo "failed to query Prometheus Operator deployment ${MONITORING_NAMESPACE}/${operator_deployment}; refusing to continue cleanup" >&2
    exit 1
  fi
  if [[ -z "${operator_ref}" ]]; then
    echo "Prometheus Operator deployment ${MONITORING_NAMESPACE}/${operator_deployment} is absent; Prometheus CR ${prometheus_cr} finalizers cannot be processed. Refusing to clear finalizers automatically; restore the Operator (./deploy/kind/monitoring-up.sh) or resolve the CR manually, then rerun." >&2
    "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get prometheus "${prometheus_cr}" -o jsonpath='{.metadata.finalizers}{"\n"}' >&2 || true
    exit 1
  fi
  if ! "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" delete prometheus "${prometheus_cr}" --wait=true --timeout=180s; then
    echo "Prometheus CR ${MONITORING_NAMESPACE}/${prometheus_cr} did not finish deleting within 180s (or the delete failed); refusing to continue cleanup and not removing finalizers automatically" >&2
    "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get prometheus "${prometheus_cr}" -o jsonpath='{.metadata.finalizers}{" / "}{.metadata.deletionTimestamp}{"\n"}' >&2 || true
    exit 1
  fi
fi

echo "Uninstalling kube-prometheus-stack"
"${HELM[@]}" uninstall "${KUBE_PROMETHEUS_STACK_RELEASE}" --namespace "${MONITORING_NAMESPACE}" --ignore-not-found --wait --timeout 5m

if ! namespace_state="$("${KCTL[@]}" get namespace "${MONITORING_NAMESPACE}" -o jsonpath='{.metadata.name}{"|"}{.metadata.labels.infergate\.io/monitoring}' --ignore-not-found)"; then
  echo "failed to query namespace ${MONITORING_NAMESPACE} before deletion; refusing to delete it" >&2
  exit 1
fi
if [[ -z "${namespace_state}" ]]; then
  echo "namespace ${MONITORING_NAMESPACE} no longer exists; skipping namespace deletion"
elif [[ "${namespace_state#*|}" == "f2" ]]; then
  echo "Deleting namespace ${MONITORING_NAMESPACE}"
  "${KCTL[@]}" delete namespace "${MONITORING_NAMESPACE}" --timeout=300s
else
  echo "namespace ${MONITORING_NAMESPACE} is no longer owned by InferGate F2; refusing to delete it" >&2
  exit 1
fi

trap - ERR
echo "F2 monitoring cleanup complete; cluster-scoped prometheus-operator CRDs remain until deploy/kind/down.sh deletes the dedicated cluster."
