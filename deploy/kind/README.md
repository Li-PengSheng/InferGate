# Kind 独立实验集群：F1 EndpointSlice 与 F2 监控

本目录提供可重建的 kind 单节点集群、固定版本清单、受限 RBAC 与实验用清单，用于 F1、F2 与 F3 的人工验证；F2 的 Helm values、ServiceMonitor、Adapter 规则/APIService 与 HPA 清单位于 [deploy/monitoring](../monitoring/)。F3 复用同一集群、监控与 HPA 清单进行固定单 Worker 与 HPA 的 240 秒对照实验，完整复现命令、数据位置与结果见 [docs/verification/F3.md](../../docs/verification/F3.md)。不接入默认 CI。

## 固定版本

| 组件 | 固定值 |
| --- | --- |
| kind | `v0.33.0`（linux-amd64 SHA256 `aee61515…8e0d`） |
| kubectl | `v1.37.0`（linux-amd64 SHA256 `6129359f…961a2f`） |
| kind 节点镜像 | `kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5` |
| client-go / api / apimachinery | `v0.37.0`（三条模块版本一致） |
| 应用镜像 | `infergate:kind-f1-v1`（本地构建并 `kind load`） |
| Gateway / Worker 并发 | Gateway 本地池 16；每个 Mock Worker 4 |
| Helm | `v3.22.2`（linux-amd64，tarball SHA256 `ceb5ab7b…9ffd`） |
| kube-prometheus-stack | Chart `96.14.0`（appVersion `v0.96.0`）；Prometheus `v3.17.0-distroless`、Operator/config-reloader `v0.96.0`（Chart tgz SHA256 `a4258567…d2f03`） |
| prometheus-adapter | Chart `5.5.0`（appVersion `v0.12.0`）；镜像 `v0.12.0`（Chart tgz SHA256 `1d65b202…f4847df`） |

完整值与官方下载地址在 [versions.env](versions.env)；F2 的固定版本在 [deploy/monitoring/versions.env](../monitoring/versions.env) 与 values 文件中，验收记录见 [docs/verification/F2.md](../../docs/verification/F2.md)。镜像 digest 由 kind v0.33.0 发布说明提供。

## 安装固定版本用户级工具

若 `kubectl` 与 `kind` 不在 PATH，可将下列二进制安装到用户目录（示例假设 `~/.local/bin` 已在 PATH）。以下命令会校验官方 SHA256：

```bash
set -euo pipefail
mkdir -p ~/.local/bin
curl -fsSLo /tmp/kubectl https://dl.k8s.io/release/v1.37.0/bin/linux/amd64/kubectl
echo "6129359f4e1f3848a5572ccb0b26cf28b8ca08cef38c95a765b2f64a2c961a2f  /tmp/kubectl" | sha256sum -c -
install -m 0755 /tmp/kubectl ~/.local/bin/kubectl
curl -fsSLo /tmp/kind https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0/kind-linux-amd64
echo "aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d  /tmp/kind" | sha256sum -c -
install -m 0755 /tmp/kind ~/.local/bin/kind
rm -f /tmp/kubectl /tmp/kind
kubectl version --client
kind version
```

Helm 不在 `mise` 管理中；F2 使用 `v3.22.2`，安装与校验如下（假设 `~/.local/bin` 已在 PATH）：

```bash
set -euo pipefail
curl -fsSLo /tmp/helm-v3.22.2-linux-amd64.tar.gz https://get.helm.sh/helm-v3.22.2-linux-amd64.tar.gz
echo "ceb5ab7ba9f8e973a79c23fe68b5932dbf4f943cb2de0679aaf54e68794a9ffd  /tmp/helm-v3.22.2-linux-amd64.tar.gz" | sha256sum -c -
tar -xzf /tmp/helm-v3.22.2-linux-amd64.tar.gz -C /tmp
install -m 0755 /tmp/linux-amd64/helm ~/.local/bin/helm
helm version --short
```

## 创建与清理

`up.sh` 只创建本项目独立集群 `infergate-f1`，使用独立 kubeconfig `~/.kube/infergate-f1.kubeconfig` 与固定 context `kind-infergate-f1`，不修改用户的默认 kubeconfig；若同名集群已存在会拒绝操作。脚本始终显式传入 `--context` 与 `--kubeconfig`。
`down.sh` 仅删除带本项目专用 kubeconfig 与对应 context 的 `infergate-f1`；若发现同名集群但缺少这些标记，会拒绝删除，避免影响用户已有集群。目标项目集群不存在时，`down.sh` 输出提示后直接成功退出，不继续删除本地残留的专用 kubeconfig 或项目镜像。

```bash
./deploy/kind/up.sh
# 清理本次创建的集群、专用 kubeconfig 与本地 app 镜像：
./deploy/kind/down.sh
```

后续命令统一显式指定本项目 context（建议在 shell 中导出）：

```bash
export KUBECONFIG="$HOME/.kube/infergate-f1.kubeconfig"
export CTX=kind-infergate-f1
kubectl --context "$CTX" -n infergate get pods -o wide
```

F2 监控栈复用同一专用集群与 kubeconfig/context（不操作默认 kubeconfig）：`monitoring-up.sh` 仅在 `monitoring` namespace 不存在或已带 `infergate.io/monitoring=f2` 时安装/升级固定 Chart 并应用 Worker ServiceMonitor（非 F2 所有或归属查询异常时拒绝），**不启用 HPA**；`monitoring-down.sh` 先验证同一归属，再卸载监控并在验证后删除 F2 所有的 `monitoring` namespace，保留 cluster-scoped CRD，不自动删除 HPA；Operator 缺失/查询异常或 Prometheus CR 清理超时输出诊断并保留现场，不自动清空 finalizers。HPA 仅通过下面的独立清单启停：

```bash
./deploy/kind/monitoring-up.sh
kubectl --context "$CTX" apply -f deploy/monitoring/manifests/20-worker-hpa.yaml
kubectl --context "$CTX" delete -f deploy/monitoring/manifests/20-worker-hpa.yaml
# 卸载监控；完整集群清理仍由 down.sh 执行：
./deploy/kind/monitoring-down.sh
```

两个脚本均有显式超时与失败诊断；清理顺序、Prometheus CR finalizer 残留处理、namespace 归属保护与就绪判定验证见 [docs/verification/F2.md](../../docs/verification/F2.md) 第 4.3、4.5 节与 [docs/ISSUES.md](../../docs/ISSUES.md) 的 F2-01/F2-04/F2-05。

## 实验访问方式

Gateway 与 Worker 的 Service 均为 ClusterIP；Gateway 管理端口 9092 与 Worker 管理端口 9091 不进入 Service，也不发布到宿主机。实验通过 `kubectl port-forward` 访问 Gateway HTTP，通过逐 Pod 的 port-forward 读取 Worker `/metrics`。

```bash
kubectl --context "$CTX" -n infergate port-forward svc/infergate-gateway 18080:8080
# 仅容器内本地触发排空（与 preStop 相同命令；非本地 Pod IP 请求会被 403 拒绝）：
# kubectl --context "$CTX" -n infergate exec <worker-pod> -- /usr/local/bin/worker drain

# 非流式推理（合成演示密钥）
curl -sS http://127.0.0.1:18080/v1/chat/completions \
  -H 'Authorization: Bearer infergate-kind-demo-synthetic-key-not-for-production' \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"hello"}]}'
# 流式 SSE
curl -sSN http://127.0.0.1:18080/v1/chat/completions \
  -H 'Authorization: Bearer infergate-kind-demo-synthetic-key-not-for-production' \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","stream":true,"messages":[{"role":"user","content":"hello"}]}'
```

Pod UID、逐 Pod 指标与缩容时间线示例：

```bash
kubectl --context "$CTX" -n infergate get pods -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.uid}{" "}{.status.podIP}{"\n"}{end}'
# 逐个 Worker Pod：
kubectl --context "$CTX" -n infergate port-forward pod/<worker-pod> 19091:9091
curl -sS http://127.0.0.1:19091/metrics | grep -E 'mock_worker_(active_requests|requests)'
```

F2 监控链路可从 Prometheus 与 Custom Metrics API 读取（相关 Service 均为 ClusterIP，仅集群内或 API proxy/本地 port-forward 访问）：

```bash
kubectl --context "$CTX" get --raw '/api/v1/namespaces/monitoring/services/infergate-monitoring-prometheus:9090/proxy/api/v1/query?query=mock_worker_active_requests'
kubectl --context "$CTX" get --raw '/apis/custom.metrics.k8s.io/v1beta2/namespaces/infergate/pods/*/mock_worker_active_requests'
```

完整实验步骤、原始证据位置与结论见 [docs/verification/F1.md](../../docs/verification/F1.md)；F2 见 [docs/verification/F2.md](../../docs/verification/F2.md)。

## 清单范围与边界

- `manifests/00-namespace.yaml`：独立 `infergate` namespace。
- `manifests/10-rbac.yaml`：Gateway ServiceAccount 仅具备本 namespace 的 EndpointSlice `list/watch` 权限（无 `get`、无跨 namespace 权限）。
- `manifests/15-secret.yaml`：仅含本地演示用合成 API Key，不是真实凭据。
- `manifests/20-worker.yaml`：Worker Deployment/Service、`/readyz` readiness、`/healthz` liveness、`preStop` 以 `exec` 执行 `/usr/local/bin/worker drain`（容器内回环触发幂等 `/drain`）、`terminationGracePeriodSeconds: 30` 与 10s 优雅排空预算；管理端口不进入 Service。`/drain` 仅接受回环 `RemoteAddr`，非本地请求即使伪造 `X-Forwarded-For` 也返回 403。
- `manifests/30-gateway.yaml`：Gateway Deployment/Service、固定 1 副本、本地池 16、每实例容量 4、ServiceAccount/RoleBinding、`/readyz` readiness 与 `/healthz` liveness 探针；不配置 HPA。
- [deploy/monitoring](../monitoring/)：`kube-prometheus-stack-values.yaml`（轻量 Operator + Prometheus，显式固定镜像标签）、`prometheus-adapter-values.yaml`（仅 `mock_worker_active_requests` 规则与 v1beta2 APIService 补充）、`manifests/00-namespace.yaml`、`manifests/10-worker-servicemonitor.yaml`（复用 Worker Service 的 `targetPort: 9091`）与 `manifests/20-worker-hpa.yaml`；完整固定版本在 `versions.env`。
- `monitoring-up.sh` / `monitoring-down.sh`：沿用专用 kubeconfig/context，Chart 固定 `kube-prometheus-stack 96.14.0` 与 `prometheus-adapter 5.5.0`；监控只在 `monitoring` namespace 部署 Operator、Prometheus 与 Adapter，不部署 Grafana、Alertmanager、node-exporter 或 kube-state-metrics；所有监控 Service 为 ClusterIP，无 NodePort/LoadBalancer/Ingress，管理端口不经 Service/宿主机暴露。
- F2 HPA 只针对 `mock-llm-worker` Deployment（`autoscaling/v2`、min 1、max 4、Pods 指标 `mock_worker_active_requests`、AverageValue 3、scaleDown 稳定窗口 120 秒）；无 Gateway HPA，无 CPU/内存指标。Gateway 队列/拒绝指标目前未配置 ServiceMonitor，F3 通过 Observer 经 API proxy 读取 Gateway 原始指标，逐 Pod 指标由 ServiceMonitor 抓取。
- Gateway ServiceAccount 权限保持不变；Worker `automountServiceAccountToken: false`；监控准入不扩大应用侧权限。
- 首次清理发现的 Prometheus CR finalizer 残留已在 `c3def50` 修复并复测；`1efe3e2` 增加 namespace 归属保护与就绪判定收紧（见 [docs/verification/F2.md](../../docs/verification/F2.md) 4.5 与 [docs/ISSUES.md](../../docs/ISSUES.md) F2-01/F2-04/F2-05）。F2 的扩展只覆盖 1→2→3 扩容与短时读数；完整 1→4→1 对照由 F3 复用同一 HPA 清单完成。
- Worker 发现限定 IPv4 与命名端口 `grpc`；IPv6、未就绪、terminating、缺少 targetRef/UID 或冲突端点的保守处理见实现与验证文档。
- 单控制面 kind 集群用于验证生命周期；watch 断线重连仅由 fake client 测试覆盖，不等同于真实集群网络中断实验。
