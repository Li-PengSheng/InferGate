# F1：kind 与 EndpointSlice 动态 Worker 验收

本目录提供可重建的 kind 单节点集群、固定版本清单、受限 RBAC 与实验用清单。**只用于 F1 的人工验收**，不接入默认 CI，也不包含 F2 的 ServiceMonitor、Prometheus Adapter 或 HPA。

## 固定版本

| 组件 | 固定值 |
| --- | --- |
| kind | `v0.33.0`（linux-amd64 SHA256 `aee61515…8e0d`） |
| kubectl | `v1.37.0`（linux-amd64 SHA256 `6129359f…961a2f`） |
| kind 节点镜像 | `kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5` |
| client-go / api / apimachinery | `v0.37.0`（三条模块版本一致） |
| 应用镜像 | `infergate:kind-f1-v1`（本地构建并 `kind load`） |
| Gateway / Worker 并发 | Gateway 本地池 16；每个 Mock Worker 4 |

完整值与官方下载地址在 [versions.env](versions.env)。镜像 digest 由 kind v0.33.0 发布说明提供。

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

## 创建与清理

`up.sh` 只创建本项目独立集群 `infergate-f1`，使用独立 kubeconfig `~/.kube/infergate-f1.kubeconfig` 与固定 context `kind-infergate-f1`，不修改用户的默认 kubeconfig；若同名集群已存在会拒绝操作。脚本始终显式传入 `--context` 与 `--kubeconfig`。
`down.sh` 仅删除带本项目专用 kubeconfig 与对应 context 的 `infergate-f1`；若发现同名集群但缺少这些标记，会拒绝删除，避免影响用户已有集群。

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

完整实验步骤、原始证据位置与结论见 [docs/verification/F1.md](../../docs/verification/F1.md)。

## 清单范围与边界

- `manifests/00-namespace.yaml`：独立 `infergate` namespace。
- `manifests/10-rbac.yaml`：Gateway ServiceAccount 仅具备本 namespace 的 EndpointSlice `list/watch` 权限（无 `get`、无跨 namespace 权限）。
- `manifests/15-secret.yaml`：仅含本地演示用合成 API Key，不是真实凭据。
- `manifests/20-worker.yaml`：Worker Deployment/Service、`/readyz` readiness、`/healthz` liveness、`preStop` 以 `exec` 执行 `/usr/local/bin/worker drain`（容器内回环触发幂等 `/drain`）、`terminationGracePeriodSeconds: 30` 与 10s 优雅排空预算；管理端口不进入 Service。`/drain` 仅接受回环 `RemoteAddr`，非本地请求即使伪造 `X-Forwarded-For` 也返回 403。
- `manifests/30-gateway.yaml`：Gateway Deployment/Service、固定 1 副本、本地池 16、每实例容量 4、ServiceAccount/RoleBinding、独立探针；不配置 HPA。
- Worker 发现限定 IPv4 与命名端口 `grpc`；IPv6、未就绪、terminating、缺少 targetRef/UID 或冲突端点的保守处理见实现与验证文档。
- 单控制面 kind 集群用于验证生命周期；watch 断线重连仅由 fake client 测试覆盖，不等同于真实集群网络中断实验。
