#!/usr/bin/env bash
# 在已存在的 F2 独立 kind 集群上安装/升级轻量监控，并应用 Worker ServiceMonitor。
# 只操作 versions.env 固定的专用 kubeconfig/context；不创建/删除集群、不自动启用 HPA。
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

helm_version="$(helm version --short | cut -d+ -f1)"
if [[ "${helm_version}" != "${HELM_VERSION}" ]]; then
  echo "helm version ${helm_version} does not match pinned ${HELM_VERSION}" >&2
  exit 1
fi
if [[ ! -f "${KIND_KUBECONFIG}" ]]; then
  echo "dedicated kubeconfig ${KIND_KUBECONFIG} not found; run deploy/kind/up.sh first" >&2
  exit 1
fi
if ! kubectl --kubeconfig "${KIND_KUBECONFIG}" config get-contexts "${KIND_CONTEXT}" >/dev/null 2>&1; then
  echo "context ${KIND_CONTEXT} not found in ${KIND_KUBECONFIG}" >&2
  exit 1
fi
if ! "${KCTL[@]}" -n "${K8S_NAMESPACE}" get deployment/mock-llm-worker >/dev/null 2>&1; then
  echo "deployment ${K8S_NAMESPACE}/mock-llm-worker not found; run deploy/kind/up.sh first" >&2
  exit 1
fi

diagnose() {
  local rc=$?
  echo "monitoring-up failed (exit ${rc}); recent monitoring namespace state:" >&2
  "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get deploy,statefulset,pods -o wide >&2 || true
  "${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get events --sort-by=.lastTimestamp >&2 | tail -n 20 || true
  exit "${rc}"
}
trap diagnose ERR

echo "Applying namespace ${MONITORING_NAMESPACE}"
"${KCTL[@]}" apply -f "${REPO_ROOT}/deploy/monitoring/manifests/00-namespace.yaml"

echo "Adding/updating Helm repository ${PROMETHEUS_COMMUNITY_REPO_NAME}"
"${HELM[@]}" repo add "${PROMETHEUS_COMMUNITY_REPO_NAME}" "${PROMETHEUS_COMMUNITY_REPO_URL}" --force-update
"${HELM[@]}" repo update "${PROMETHEUS_COMMUNITY_REPO_NAME}"

echo "Installing/upgrading kube-prometheus-stack ${KUBE_PROMETHEUS_STACK_CHART_VERSION}"
"${HELM[@]}" upgrade --install "${KUBE_PROMETHEUS_STACK_RELEASE}" \
  "${PROMETHEUS_COMMUNITY_REPO_NAME}/kube-prometheus-stack" \
  --version "${KUBE_PROMETHEUS_STACK_CHART_VERSION}" \
  --namespace "${MONITORING_NAMESPACE}" \
  --values "${REPO_ROOT}/deploy/monitoring/kube-prometheus-stack-values.yaml" \
  --wait --timeout 10m
"${KCTL[@]}" -n "${MONITORING_NAMESPACE}" rollout status deployment/infergate-monitoring-operator --timeout=180s

echo "Waiting for Prometheus CR availableReplicas=1 (timeout 300s)"
prometheus_ready=0
for _ in $(seq 1 60); do
  available="$("${KCTL[@]}" -n "${MONITORING_NAMESPACE}" get prometheus "${KUBE_PROMETHEUS_STACK_FULLNAME}-prometheus" -o jsonpath='{.status.availableReplicas}' 2>/dev/null || true)"
  if [[ "${available}" == "1" ]]; then
    prometheus_ready=1
    break
  fi
  sleep 5
done
if [[ "${prometheus_ready}" != "1" ]]; then
  echo "Prometheus ${KUBE_PROMETHEUS_STACK_FULLNAME}-prometheus did not become available within 300s" >&2
  exit 1
fi

echo "Applying Worker ServiceMonitor"
"${KCTL[@]}" apply -f "${REPO_ROOT}/deploy/monitoring/manifests/10-worker-servicemonitor.yaml"

echo "Waiting for a ready Worker scrape target (timeout 180s)"
# Prometheus 即时查询 count(up{namespace="infergate"} == 1)，仅检查 API 结果中存在样本。
encoded_query='count(up%7Bnamespace%3D%22infergate%22%7D%20%3D%3D%201)'
query_path="/api/v1/namespaces/${MONITORING_NAMESPACE}/services/${PROMETHEUS_SERVICE_NAME}:${PROMETHEUS_SERVICE_PORT}/proxy/api/v1/query?query=${encoded_query}"
target_ready=0
for _ in $(seq 1 36); do
  response="$("${KCTL[@]}" get --raw "${query_path}" 2>/dev/null || true)"
  if grep -q '"status":"success"' <<<"${response}" && grep -q '"value":' <<<"${response}"; then
    target_ready=1
    break
  fi
  sleep 5
done
if [[ "${target_ready}" != "1" ]]; then
  echo "Prometheus did not report a ready target for namespace ${K8S_NAMESPACE} within 180s" >&2
  exit 1
fi

echo "Installing/upgrading prometheus-adapter ${PROMETHEUS_ADAPTER_CHART_VERSION}"
"${HELM[@]}" upgrade --install "${PROMETHEUS_ADAPTER_RELEASE}" \
  "${PROMETHEUS_COMMUNITY_REPO_NAME}/prometheus-adapter" \
  --version "${PROMETHEUS_ADAPTER_CHART_VERSION}" \
  --namespace "${MONITORING_NAMESPACE}" \
  --values "${REPO_ROOT}/deploy/monitoring/prometheus-adapter-values.yaml" \
  --wait --timeout 5m

for apiservice in v1beta1.custom.metrics.k8s.io v1beta2.custom.metrics.k8s.io; do
  echo "Waiting for APIService ${apiservice} Available (timeout 180s)"
  available=0
  for _ in $(seq 1 60); do
    status="$("${KCTL[@]}" get apiservice "${apiservice}" -o jsonpath='{.status.conditions[?(@.type=="Available")].status}' 2>/dev/null || true)"
    if [[ "${status}" == "True" ]]; then
      available=1
      break
    fi
    sleep 3
  done
  if [[ "${available}" != "1" ]]; then
    echo "APIService ${apiservice} did not become Available within 180s" >&2
    "${KCTL[@]}" get apiservice "${apiservice}" -o yaml >&2 || true
    exit 1
  fi
done

trap - ERR
echo
echo "F2 monitoring ready."
echo "  Prometheus (ClusterIP only): ${PROMETHEUS_SERVICE_NAME}.${MONITORING_NAMESPACE}.svc:${PROMETHEUS_SERVICE_PORT}"
echo "  ServiceMonitor: ${MONITORING_NAMESPACE}/mock-llm-worker -> ${K8S_NAMESPACE}/mock-llm-worker Pod 9091, interval 5s"
echo "  Adapter APIServices: v1beta1/v1beta2.custom.metrics.k8s.io Available"
echo "HPA is NOT applied by this script. Enable it independently for F2-T06:"
echo "  KUBECONFIG=${KIND_KUBECONFIG} kubectl --context ${KIND_CONTEXT} apply -f ${REPO_ROOT}/deploy/monitoring/manifests/20-worker-hpa.yaml"
