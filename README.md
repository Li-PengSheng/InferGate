# InferGate

用 Go 构建的大模型推理网关，提供统一的聊天补全接口，支持普通响应和 SSE 流式响应。核心工程目标是让有限推理容量下的排队、拒绝、取消、故障隔离和扩缩容行为可观测、可测试，并验证网关与 Worker 两端资源最终都能可靠归还。

**设计基线：v1.0.1。** 最新任务进度与验收状态见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 当前状态（Sprint 1 软件部分已完成：A1–C1、D2 与 C2/C4 已验收；D1 离线验收通过、真机 NVIDIA GPU 待验；Sprint 2 与 Sprint 3 · E1、F1、F2 已验收；F3 实验与文档已完成，待 GPT 审查与用户验收，ROADMAP 未勾选）

### 已实现（A1 `568a4b1`、A2 `5b7c584`、A3 `109f6c4`、A4 `9bf65c7`、B1 `a2376a8`、B2 `a0e45ab`、B3 `cd2d07f`、C1 `53a16bd`、D1 离线 `8abd73a`、D2 `45f1b97`、C2/C4 `d7e4c0d`；F1、F2 已验收；F3 实验完成待审）

- **单仓双进程与工程基础（A1/A2）**：单 Go Module（`github.com/Li-PengSheng/InferGate`，Go 1.27.5）、环境变量配置校验（`internal/config`）、HTTP `/healthz` 与优雅停机（`internal/httpserver`）、`inference.v1` Protobuf 契约与 Buf v2 离线代码生成（[api/proto/inference/v1/inference.proto](api/proto/inference/v1/inference.proto)、[gen/inference/v1/](gen/inference/v1/)）、`Makefile` 与 GitHub Actions CI（[.github/workflows/ci.yml](.github/workflows/ci.yml)）。
- **gRPC Worker 与 Mock Unary 推理（A3）**：基于 `sync.Mutex` + 计数器的非阻塞本地硬并发准入（`internal/worker`）、可取消确定性回显 Mock 执行器（`internal/backend`）、`Generate`/`GetStatus` gRPC 服务与结构化 `google.rpc.ErrorInfo`（`internal/grpcserver`），以及管理 HTTP + gRPC 双端口共享停机预算协调（`cmd/worker`）。
- **Gin HTTP Gateway 与双层并发保护（A4）**：基于 `gin.New()` 复用 `internal/httpserver.Serve`（关闭尾斜杠自动重定向、统一 404/405 JSON 错误），提供免鉴权免限流的 `GET /healthz` 与非流式 `POST /v1/chat/completions`（不伪造 `/readyz`）；支持唯一静态 Bearer 鉴权（401）、非阻塞入口 Handler 限流（429 `max_handlers_reached`，与 Worker 满载 429 `capacity_full` 双层独立）、`1 MiB` 请求体硬限制（413）、原始 UTF-8 与未配对代理项校验（400）、静态模型别名隔离与一次性 `max_tokens` 解析。
- **请求上下文取消传播与连接生命周期（A4）**：Gateway 生命周期内复用单个 `grpc.ClientConn`（`internal/workerclient`，延迟建连、关闭 `WaitForReady`、先排空 HTTP 后唯一关闭）；端到端总超时预算覆盖请求体读取（`http.ResponseController.SetReadDeadline`）与 Worker RPC 两个阶段；HTTP/1.x 提前拒绝携带未读正文时主动关闭连接并过期读截止时间，防止客户端与服务端连接协程阻塞；HTTP 客户端取消直达 Worker 并验证两端名额归零。
- **流式推理与 SSE 背压（B1）**：Worker 新增与 Unary 共享 `Admission` 的 `GenerateStream` 与按 UTF-8 rune 切分的确定性 Mock 流式执行器；Gateway 复用同一 `grpc.ClientConn` 实现严格串行 SSE 状态机（`Init → Streaming → AwaitEOF`），支持 `stream=true`、`stream_options.include_usage`、工具调用分片、`optional usage` 保真、首帧前后错误分离、`SetWriteDeadline` fail-closed + 穿透 Gin 的 `FlushError` 传播与单事件大小硬限制。
- **本地 Ollama 与远程 OpenAI 兼容后端接入（B2）**：Worker 支持经 `INFERGATE_WORKER_BACKEND=ollama` 切换为本地 Ollama HTTP 执行器（Unary JSON 与流式 NDJSON，支持可选 `INFERGATE_WORKER_OLLAMA_NUM_THREAD`，不支持的工具能力准入前明确返回 400）；Gateway 支持静态配置可选远程 OpenAI 兼容模型池（独立有界并发、独立上游密钥、禁重定向、不依赖 Worker 在线），并与本地池共用同一套 B1 SSE 状态机与协议转换层。真实模型验收记录见 [docs/verification/B2.md](docs/verification/B2.md)。
- **请求取消、截止时间传播与跨层资源回收（B3）**：补齐 `OpenAICompatStream.Recv` 与 `OllamaExecutor.GenerateStream` 在已缓存多帧、读取后取消窗口及上游提前干净 EOF 时的上下文优先错误收口（`B3-01`）；完成 `B3-T01`–`B3-T12` 专项离线、真实双进程 TCP（受控 Ollama/远程上游）及并发场景 A–D（执行器延迟退出保容、正常完成与取消竞争服务端终态唯一、连续取消恢复、共享连接隔离）验收，并留存真实 Ollama 首帧后取消与恢复复测记录（见 [docs/verification/B3.md](docs/verification/B3.md)）。
- **真实双进程 TCP 验收**：通过编译真实 `cmd/gateway` 与 `cmd/worker` 二进制及 `-race` 集成测试，验证 Mock / Ollama / 远程兼容上游的 Unary 与 Streaming 文本及工具协议保真、池间隔离、Worker 离线时远程池可用、队列背压与快速拒绝、取消与超时回收及优雅停机端口释放。
- **Gateway 单层有界 FIFO 队列与容量原子预留（C1）**：新增仅依赖 Go 标准库的 `internal/scheduler` 包，实现每模型池单层有界 FIFO 队列、单临界区不可分割的 `local_reserved` 原子预留与锁内时间/取消复核（`C1-01`）、跨池共享实例无分配唤醒、排队取消/超时与停机唤醒；接入 `internal/gateway` 与 `cmd/gateway` 统一管理本地与远程池的 Unary/SSE 生命周期，且等待路径无阻塞日志回调（`C1-02`）。三层验收矩阵与证据归属见 [docs/verification/C1.md](docs/verification/C1.md)。
- **Worker GPU 显存保护与故障回退（D1 软件与离线验收通过，真机待验）**：新增 `internal/gpuguard` 包，基于官方 `github.com/NVIDIA/go-nvml v0.13.5-1`（`linux && cgo`）与同 UUID `nvidia-smi` 子进程组超时回退实现 90%/85% 双阈值迟滞保护、5 秒样本过期（含 `PAUSED → STALE → 88%` 迟滞记忆保持）与单所有者有界停机模型；接入 Worker `Admission`、Unary/Stream 准入（`GPU_GUARD`/`GPU_STALE` → HTTP 503）及 `GetStatus` optional 字段，Mock 与未启用保护的 CPU Ollama 路径及 `CGO_ENABLED=0` 均不依赖 NVIDIA 驱动。离线验收矩阵与真机复现步骤见 [docs/verification/D1.md](docs/verification/D1.md)（真实 NVIDIA GPU 实测待硬件环境补测）。
- **静态多 Worker 路由与健康故障隔离（D2 已验收）**：支持 `INFERGATE_GATEWAY_WORKERS` JSON 静态实例列表并兼容旧单节点变量；每实例长期复用唯一 `grpc.ClientConn`，运行独立串行健康探测（1s 周期、连续 2 次成功开放、5s 状态与 GPU 样本独立过期、进程 `worker_id` 变更重确认）；Gateway 严格按 `Lease.InstanceID()` 派发 Unary/Stream 请求，遇真实可用性故障先于 `lease.Release()` 同步隔离并以单调版本号防止旧探测覆盖新故障（绝不重放或跨节点重试），远程兼容池在全部 Worker 离线时仍独立可用。验收矩阵与三进程复现实验见 [docs/verification/D2.md](docs/verification/D2.md)。

- **可靠性合并回归与测试效率优化（C2/C4 已验收）**：复用 B3/C1/D2 与停机测试完成 `C2-01`–`C2-10`、`C4-01`–`C4-10` 合并可靠性回归，收敛 `RouterConfig.WorkerResolver`（关闭 `D2-05`）并移除仅测试使用的生产导出方法，新增可选日常开发目标 `make race-fast`（默认 `make check` 与 CI 保持不变）。验收映射与耗时对照见 [docs/verification/C2-C4.md](docs/verification/C2-C4.md)。

- **隔离 Mock 下的背压对照实验（E1 已验收）**：固定执行容量与到达轨迹，对比 A 直接并发（QueueCapacity=0，429 `capacity_full`）、B 仅限制等待时间（256，突发出现 429 `queue_full`）、B′ 补充对照（512，独立三轮正式实验与一轮诊断）与 C 完整背压（16）；区分 HTTP 429 主动拒绝与 HTTP 504 排队超时，记录成功吞吐、拒绝/超时率、成功延迟、排队 P95 桶估算、两端采样观测峰值、IdleStableTime（含 1s 稳定确认窗口）与事后 OverloadRecoveryTime；原始数据持久化于仓库外（未提交）。详见 [docs/verification/E1.md](docs/verification/E1.md)。
- **Kubernetes EndpointSlice 动态发现与 Worker 排空（F1 已验收）**：新增 [internal/k8sdiscovery](internal/k8sdiscovery) 使用 client-go v0.37.0 typed discovery client 与专用 EndpointSlice SharedInformer，显式 `INFERGATE_GATEWAY_DISCOVERY_MODE=kubernetes` 启用且与静态 Worker 配置互斥；List/Watch 按 `kubernetes.io/service-name` 过滤，启动等待缓存同步，回调仅发非阻塞合并通知，单协调循环读取全量缓存、按 Pod UID 聚合去重并幂等调用现有 Registry；同一 UID 同时出现 ready 与 terminating/未就绪/异常端口时由非可派发状态阻断，两个不同 UID 共享同一 IP:port 时全部保守阻断，缺失 targetRef/UID、IPv6/FQDN 与未使用命名端口的端点跳过。Worker 管理端口新增内部 `GET /readyz` 与仅接受回环 `RemoteAddr` 的幂等 `GET /drain`；preStop 通过同一 worker 二进制的 `worker drain` 子命令在容器内触发，SIGTERM 仍走现有有界 GracefulStop；[deploy/kind](deploy/kind/README.md) 提供固定版本、独立集群/namespace/context、最小权限 EndpointSlice list/watch RBAC、探针、preStop、requests/limits 与清理脚本。已通过 fake client/informer 测试与真实 kind v1.37.0 的 1→2→4→2→1→0→1、Pod 删除重建、Unary/Stream 与逐 Pod 指标验收；详细时间线、Pod UID 与证据边界见 [docs/verification/F1.md](docs/verification/F1.md)。已通过 GPT 最终源码复审与用户验收，按收尾流程合并至 `main`，ROADMAP 中 F1 已勾选；保留 D1 真机待验、IPv4 限制、watch 真实断网未验证与 preStop 证据边界。

- **Kubernetes 自定义指标与 HPA（F2 已验收）**：新增 [deploy/monitoring](deploy/monitoring/) 轻量 kube-prometheus-stack（仅 Operator + 单副本 Prometheus，显式固定 Chart/镜像，关闭 Grafana、Alertmanager、node-exporter、kube-state-metrics 等）与 prometheus-adapter 5.5.0（只暴露 `mock_worker_active_requests` 即时 Gauge）values、ServiceMonitor（复用现有 Worker Service 的 `targetPort: 9091`，每 5s 抓取每个就绪 Pod 的 `/metrics`，不新增 metrics Service）、仅该指标的 Adapter 规则与 APIService 版本补充、独立 `autoscaling/v2` HPA（`mock-llm-worker`，min 1/max 4，Pods 指标 AverageValue 3，scaleDown 稳定窗口 120 秒）。[deploy/kind](deploy/kind/README.md) 增加 `monitoring-up.sh`/`monitoring-down.sh`；监控组件在独立 `monitoring` namespace，Service 仅 ClusterIP，Gateway ServiceAccount 保持不变，Worker 不挂载 token。已用真实 kind v1.37.0 完成逐 Pod 原始/Prometheus/Custom Metrics API 对照、2/4 副本、Pod 删除重建、传播延迟、HPA conditions/currentMetrics、Unary/Stream 回归与清理修复（F2-01）。详细数据、版本与限制见 [docs/verification/F2.md](docs/verification/F2.md)。已通过 GPT 第二轮复审与用户验收，按收尾流程合并至 main，ROADMAP F2 已勾选；未进入 F3。F2 的 HPA 验证仅覆盖 1→2→3 扩容与短时读数，未执行 F3 的 1→4→1 对照实验。

- **固定单 Worker 与 Worker HPA 弹性扩缩对照实验（F3 实验完成，待审查验收）**：在独立 kind 集群以 14 RPS × 240s 合法 Unary 开放负载比较 A（固定单 Worker、无 HPA）与 B（F2 `mock_worker_active_requests` HPA，1–4 副本）。B 实际完成 1→2→3→4→1，每个新增 Pod 真实接流；A 全程 968 成功/2392 个 504 `queue_timeout`，B 全程 3171 成功/189 个 504（全部在过渡期），B 稳态 2607/2607 成功、14.009 成功/s（A 同窗口 744/2607、3.995/s）。原始数据与 SHA256SUMS 在 `/home/lmy/verification-data/InferGate/F3`，不提交 Git；时间线、逐 Pod 完成量、复现/清理命令与证据边界见 [docs/verification/F3.md](docs/verification/F3.md)。F3 尚未经审查验收，ROADMAP 未勾选。

### 尚未实现（后续阶段）

- Sprint 1：软件部分已完成；D1 真实 NVIDIA 硬件对照实验仍待硬件环境补测。
- Sprint 2：D3（Prometheus、Grafana、OpenTelemetry、Jaeger 与 5 服务 Docker Compose 本地观测栈）已通过最终复审与验收并合并 main（详见 [docs/verification/D3.md](docs/verification/D3.md)）；D3.1 本地 pprof 已通过最终复审与验收并合并 main（详见 [docs/verification/D3.1.md](docs/verification/D3.1.md)）。
- Sprint 3：E1 隔离 Mock 背压对照实验已通过最终复审与验收并合并 main（详见 [docs/verification/E1.md](docs/verification/E1.md)）；F1 已通过 GPT 最终复审与验收并合并 main（详见 [docs/verification/F1.md](docs/verification/F1.md)）；F2 已通过 GPT 第二轮复审与用户验收并合并 main（详见 [docs/verification/F2.md](docs/verification/F2.md)）；F3 固定单 Worker 与 HPA 的 240 秒对照实验已完成正式实验、文档与清理，待 GPT 审查与用户验收（ROADMAP 未勾选，详见 [docs/verification/F3.md](docs/verification/F3.md)）。

## 目标架构

```mermaid
flowchart TD
    C[客户端] -->|HTTP / SSE| G[Gateway]
    G --> Q[按模型池排队与预留]
    Q -->|HTTP| R[远程模型 API]
    Q -->|gRPC| W[Worker 即时准入]
    W --> M[Mock]
    W --> O[Ollama]
```

只有 Gateway 排队，Worker 独立执行并发硬上限；v1 限定单 Gateway，Kubernetes 扩缩容实验仅针对 Mock Worker。当前已完成 A1–C1（支持 Mock、本地 Ollama 与可选远程 OpenAI 兼容模型池的 Unary/SSE 推理、单层有界 FIFO 队列与原子容量预留及跨层取消回收）；F1 已通过最终复审并接入 EndpointSlice 动态 Worker 与 kind 部署；F2 已通过复审并完成独立 kind 集群的逐 Pod 自定义指标与 HPA 验收（仅覆盖 1→2→3，未进入 F3），本地开发使用明文 gRPC（仅限受控本机/内网测试环境）。

## 开发环境（WSL Debian + mise）

在 Debian WSL 仓库根目录运行。项目通过 [mise.toml](mise.toml) 统一固定开发与代码生成工具链版本（无需单独安装 `protoc`），Module 路径为 `github.com/Li-PengSheng/InferGate`：

| 工具 | 固定版本（`mise.toml`） | 用途 |
|---|---|---|
| `go` | `1.27.5` | Go 编译器与测试工具链（`GOOS=linux`，`CGO_ENABLED=1`） |
| `buf` | `1.76.0` | Protobuf lint、breaking 检查与离线代码生成 |
| `protoc-gen-go` | `1.36.12` | 生成 Go Protobuf 消息代码（与 `google.golang.org/protobuf v1.36.12` 对齐） |
| `protoc-gen-go-grpc` | `1.6.2` | 生成 Go gRPC 客户端/服务端接口代码 |

```bash
cd ~/code/InferGate
mise install
mise current
mise exec -- go version
mise exec -- buf --version
mise exec -- protoc-gen-go --version
mise exec -- protoc-gen-go-grpc --version
```

## 目录结构

```text
.
├── .github/workflows/ci.yml
├── api/proto/inference/v1/inference.proto
├── cmd/
│   ├── gateway/{main.go, main_test.go}         # Gateway Gin HTTP + 共享 Worker ClientConn 装配与停机
│   └── worker/{main.go, admin.go, drain.go, main_test.go} # Worker 管理 HTTP（含 /readyz、回环 /drain）、drain 子命令 + gRPC 装配与停机
├── deploy/kind/                                # F1/F2 kind 清单、固定版本、RBAC 与启停脚本（不进入默认 CI）
├── deploy/monitoring/                          # F2 监控 values、ServiceMonitor、APIService 与 HPA 清单
├── docs/{ISSUES.md, InferGate-Handbook.md, ROADMAP.md, SPEC.md}
├── docs/verification/                           # 各阶段验收记录（含 F1.md、F2.md）
├── gen/inference/v1/{inference.pb.go, inference_grpc.pb.go}
├── internal/
│   ├── backend/                                # Mock、Ollama HTTP 与远程 OpenAI 兼容 HTTP 执行器
│   ├── config/                                 # Gateway 与 Worker 环境变量解析与启动校验
│   ├── gateway/                                # Gin 路由、鉴权、入口限流、DTO、错误映射与串行 SSE 状态机
│   ├── grpcserver/                             # Generate / GenerateStream / GetStatus RPC 与结构化错误映射
│   ├── httpserver/                             # 公共 HTTP /healthz 与优雅停机
│   ├── k8sdiscovery/                           # EndpointSlice typed client + SharedInformer 与 Registry 全量协调（F1）
│   ├── scheduler/                              # 每池单层有界 FIFO 队列、local_reserved 原子预留与跨池唤醒（C1）
│   ├── gpuguard/                               # Worker GPU 显存双阈值保护、采样器及 NVML/nvidia-smi Reader
│   ├── worker/                                 # 非阻塞硬并发准入与执行器小接口
│   └── workerclient/                           # 可复用单实例 Worker gRPC Unary/Stream 客户端
├── tests/
│   ├── integration/                            # 真实双进程 TCP 集成测试（A1–C1、D2、F1）
│   └── proto/inference_test.go
├── AGENTS.md
├── GEMINI.md
├── Makefile
├── buf.gen.yaml
├── buf.yaml
├── go.mod
├── go.sum
└── mise.toml
```

## 环境变量配置（A1–F1）

仅支持通过环境变量覆盖内置默认值，不读取 `.env` 或 YAML，不支持热更新。显式空值、非法地址/端口、越界容量或非法时长均会在启动期直接报错并非零退出（仅报告出错字段，不打印完整配置或密钥）。详细校验规则以 [docs/SPEC.md](docs/SPEC.md) 第 1 节为准。

| 进程 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| Gateway | `INFERGATE_GATEWAY_HTTP_ADDR` | `:8080` | Gateway HTTP 监听地址（`host:port`） |
| Gateway | `INFERGATE_GATEWAY_ADMIN_ADDR` | `127.0.0.1:9092` | Gateway 内部管理端口（仅暴露 `GET /metrics`，禁止与 `HTTP_ADDR` 相同） |
| Gateway / Worker | `INFERGATE_OTEL_ENABLED` | `false` | 是否启用 OpenTelemetry OTLP gRPC Trace 导出（默认关闭，离线无外部依赖） |
| Gateway / Worker | `INFERGATE_OTEL_EXPORTER_OTLP_ENDPOINT` | `127.0.0.1:4317` | OTLP gRPC 收集器地址（仅启用 OTel 时校验） |
| Gateway / Worker | `INFERGATE_OTEL_SERVICE_NAME` | `infergate-gateway` / `infergate-worker` | OTel `service.name` 资源属性 |
| Gateway / Worker | `INFERGATE_OTEL_SAMPLE_RATIO` | `1.0` | OTel 采样率（`[0.0, 1.0]`） |
| Gateway | `INFERGATE_GATEWAY_PPROF_ENABLED` | `false` | 是否启用 Gateway 本地 pprof 诊断端口（默认关闭，不创建监听器或服务协程） |
| Gateway | `INFERGATE_GATEWAY_PPROF_ADDR` | `127.0.0.1:6060` | pprof 监听地址（仅允许显式回环 IP:port，不得与公开 HTTP/管理端口冲突） |
| Worker | `INFERGATE_WORKER_PPROF_ENABLED` | `false` | 是否启用 Worker 本地 pprof 诊断端口（默认关闭，不创建监听器或服务协程） |
| Worker | `INFERGATE_WORKER_PPROF_ADDR` | `127.0.0.1:6061` | pprof 监听地址（仅允许显式回环 IP:port，不得与管理 HTTP/gRPC 端口冲突） |
| Gateway | `INFERGATE_GATEWAY_MAX_HANDLERS` | `64` | 入口活跃业务 Handler 非阻塞并发上限 |
| Gateway | `INFERGATE_GATEWAY_API_KEY` | **必填（无默认）** | 静态 Bearer 鉴权密钥（仅可见 ASCII、无空白/逗号/换行；请求须仅携带唯一 `Authorization` Header） |
| Gateway | `INFERGATE_GATEWAY_WORKER_ADDR` | `127.0.0.1:50051` | 静态单 Worker gRPC 目标地址（明确 `host:port`，本地明文 gRPC；与 `INFERGATE_GATEWAY_WORKERS` 互斥；`kubernetes` 发现模式禁用） |
| Gateway | `INFERGATE_GATEWAY_WORKERS` | 未设置（兼容单节点旧变量） | 静态多 Worker JSON 数组（`[{"id":"worker-a","addr":"127.0.0.1:50051","capacity":2}]`）；与显式 `WORKER_ADDR`/`WORKER_CAPACITY` 互斥；`kubernetes` 发现模式禁用 |
| Gateway | `INFERGATE_GATEWAY_DISCOVERY_MODE` | `static` | 本地实例来源：`static` 或 `kubernetes`；静态模式出现任何 `INFERGATE_GATEWAY_K8S_*` 均拒绝启动 |
| Gateway | `INFERGATE_GATEWAY_K8S_NAMESPACE` | `kubernetes` 模式必填 | EndpointSlice 监听 namespace（DNS-1123 label） |
| Gateway | `INFERGATE_GATEWAY_K8S_SERVICE` | `kubernetes` 模式必填 | 目标 Service 名称（DNS-1035 label）；List/Watch 使用 `kubernetes.io/service-name` 标签过滤 |
| Gateway | `INFERGATE_GATEWAY_K8S_PORT_NAME` | `grpc` | 必须存在的命名 TCP 端口（IANA 端口名），不使用 `Ports[0]` |
| Gateway | `INFERGATE_GATEWAY_MODEL_ALIAS` | `mock-chat` | 对外暴露的静态模型别名 |
| Gateway | `INFERGATE_GATEWAY_UPSTREAM_MODEL` | `mock` | 转发给 Worker 的实际模型名 |
| Gateway | `INFERGATE_GATEWAY_LOCAL_MAX_CONCURRENCY` | `4` | 本地池运行并发上限（范围 `[1, 2147483647]`，C1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_WORKER_CAPACITY` | `4` | Gateway 侧每个本地 Worker 实例的容量上限（静态模式与 `kubernetes` 发现模式均使用；维护本地 `local_reserved`，不读取 Worker 环境变量，C1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_LOCAL_QUEUE_CAPACITY` | `16` | 本地池单层 FIFO 等待队列上限（范围 `[0, 65536]`；`0` 显式禁用排队，C1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_LOCAL_MAX_QUEUE_WAIT` | `2s` | 本地池最长排队时间（须 `> 0`，同时受总超时约束，C1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_DEFAULT_MAX_TOKENS` | `512` | 省略 `max_tokens` 时的池默认输出上限（A4 工程初值） |
| Gateway | `INFERGATE_GATEWAY_MAX_OUTPUT_TOKENS` | `4096` | 显式 `max_tokens` 允许上限（`<= 2147483647`） |
| Gateway | `INFERGATE_GATEWAY_REQUEST_TIMEOUT` | `10s` | 从 HTTP 入口计算的端到端请求总超时预算（须 `> 0`） |
| Gateway | `INFERGATE_GATEWAY_STREAM_WRITE_TIMEOUT` | `5s` | SSE 单次下游写与 Flush 等待上限（须 `> 0`，同时受总超时约束，B1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_MAX_SSE_EVENT_BYTES` | `65536` | 单个 SSE 事件最大字节数（`64 KiB`，范围 `[1, 2147483647]`，B1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_BASE_URL` | 未启用 | 可选远程 OpenAI 兼容 API 基础地址（配置任一 `REMOTE_*` 即启用远程池） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_API_KEY` | 启用时必填 | 远程上游独立 Bearer 密钥（严禁复用或透传 Gateway 对外密钥） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_MODEL_ALIAS` | `remote-chat` | 远程池对外模型别名（严禁与本地池别名重复） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_UPSTREAM_MODEL` | 启用时必填 | 发往远程兼容 API 的实际模型名 |
| Gateway | `INFERGATE_GATEWAY_REMOTE_MAX_CONCURRENCY` | `8` | 远程池运行并发上限（范围 `[1, 2147483647]`，B2/C1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_QUEUE_CAPACITY` | `16` | 远程池单层 FIFO 等待队列上限（范围 `[0, 65536]`；`0` 显式禁用排队，C1 工程初值） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_MAX_QUEUE_WAIT` | `2s` | 远程池最长排队时间（须 `> 0`，SPEC 初值 `2s`） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_DEFAULT_MAX_TOKENS` | `2048` | 远程池省略 `max_tokens` 时的默认输出上限（SPEC 初值） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_MAX_OUTPUT_TOKENS` | `4096` | 远程池显式 `max_tokens` 允许上限（B2 工程初值） |
| Gateway | `INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT` | `14s` | 远程池端到端请求总超时预算（SPEC 初值） |
| Worker | `INFERGATE_WORKER_ADMIN_ADDR` | `:9091` | Worker 管理 HTTP 监听地址（`GET /healthz`、`/readyz`、`/metrics` 与仅接受回环 `RemoteAddr` 的幂等 `GET /drain`；preStop 使用 `worker drain` 子命令） |
| Worker | `INFERGATE_WORKER_GRPC_ADDR` | `:50051` | Worker 内部 gRPC 监听地址（`InferenceService` + 标准 `Health`） |
| Worker | `INFERGATE_WORKER_BACKEND` | `mock` | Worker 执行器类型（`mock` 或 `ollama`，单进程仅启用一种） |
| Worker | `INFERGATE_WORKER_OLLAMA_BASE_URL` | `http://127.0.0.1:11434` | Ollama 本地 HTTP API 基础地址（B2 工程初值） |
| Worker | `INFERGATE_WORKER_OLLAMA_NUM_THREAD` | 未设置（省略） | 可选 Ollama CPU 推理线程数（单位：线程数，正整数 `<= 2147483647`）；未设置时不传 `options.num_thread`，与 `INFERGATE_WORKER_MAX_CONCURRENCY`（并发请求上限）相互独立，仅作用于 `ollama` 后端 |
| Worker | `INFERGATE_WORKER_MAX_CONCURRENCY` | `4` | 单实例本地硬并发执行上限，范围 `[1, 2147483647]` |
| Worker | `INFERGATE_WORKER_MOCK_DELAY` | `1s` | Mock 执行器单次模拟推理时延（非负 Go duration，如 `0s`/`100ms`/`1s`） |
| Worker | `INFERGATE_WORKER_ID` | 启动期自动生成 | 可选稳定实例 ID（同一进程生命周期内固定不变） |
| Worker | `INFERGATE_WORKER_SHUTDOWN_TIMEOUT` | `5s` | `SIGINT`/`SIGTERM` 后管理 HTTP 与 gRPC 共享的排空停机预算（须 `> 0`） |
| Worker | `INFERGATE_WORKER_GPU_GUARD_ENABLED` | `false` | 是否启用本地 GPU 显存保护（仅允许 `ollama` 后端，默认关闭，详见 [docs/SPEC.md](docs/SPEC.md)） |
| Worker | `INFERGATE_WORKER_GPU_UUID` | 未设置 | 启用 GPU 保护时必填，显式绑定单一 NVIDIA GPU UUID |
| Worker | `INFERGATE_WORKER_GPU_READER` | `auto` | GPU 显存采样器：`auto`（NVML 优先、失败回退同 UUID `nvidia-smi`）、`nvml` 或 `nvidia-smi` |

> 真实模型配置提示：本地默认超时 `10s` 与远程默认超时 `14s` 为 A4/SPEC 工程初值。在 CPU 推理本地 Ollama 模型或调用长思考/高延迟远程模型时，请按实际模型显式调大 `INFERGATE_GATEWAY_REQUEST_TIMEOUT` 与 `INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT`；如宿主机 CPU 推理存在线程敏感性，可在 Worker 启动时按需显式指定 `INFERGATE_WORKER_OLLAMA_NUM_THREAD`（详见 [docs/verification/B2.md](docs/verification/B2.md) 与 [docs/ISSUES.md](docs/ISSUES.md) `B2-08`/`B2-10`）。

## 运行与验证

### 1. 启动 Worker 与 Gateway（本地测试示例）

下面使用临时合成测试密钥（请勿在仓库或生产配置中复用）：

```bash
# 先构建两个二进制
mise exec -- make build

# 终端 1：启动 Worker（默认管理 HTTP :9091，内部 gRPC :50051，Mock 时延 100ms）
INFERGATE_WORKER_MOCK_DELAY=100ms ./bin/worker

# 终端 2：启动 Gateway（默认 HTTP :8080，连接 127.0.0.1:50051）
export INFERGATE_GATEWAY_API_KEY="local-dev-synthetic-key"
./bin/gateway
```

也可直接通过 `Makefile` 运行：

```bash
INFERGATE_WORKER_MOCK_DELAY=100ms mise exec -- make run-worker
INFERGATE_GATEWAY_API_KEY="local-dev-synthetic-key" mise exec -- make run-gateway
```

### 2. 健康检查与非流式聊天示例

```bash
# 进程存活检查（免鉴权、免入口限流）
curl -i http://127.0.0.1:8080/healthz
curl -i http://127.0.0.1:9091/healthz

# 非流式推理请求（HTTP -> Gin -> gRPC -> Worker Mock）
curl -i -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer ${INFERGATE_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "mock-chat",
    "messages": [
      {"role": "user", "content": "你好，InferGate！\n第二行测试"}
    ],
    "max_tokens": 128
  }'
```

成功响应示例（Mock 不伪造 `usage`，对外返回配置别名 `mock-chat`，响应头携带网关生成的 `X-Request-ID`）：

```json
{
  "id": "chatcmpl-req-...",
  "object": "chat.completion",
  "created": 1700000000,
  "model": "mock-chat",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "你好，InferGate！\n第二行测试"
      },
      "finish_reason": "stop"
    }
  ]
}
```

```bash
# 流式推理请求（HTTP -> Gin -> GenerateStream gRPC -> Worker Mock -> SSE）
curl -N -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer ${INFERGATE_GATEWAY_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "mock-chat",
    "messages": [
      {"role": "user", "content": "你好，InferGate！\n流式增量测试"}
    ],
    "max_tokens": 128,
    "stream": true,
    "stream_options": {"include_usage": true}
  }'
```

### 3. 错误响应格式说明

所有非流式错误均返回统一 JSON 信封并携带 `X-Request-ID`（绝不回显原始请求正文、密钥或 gRPC 内部错误原文）：

```json
{
  "error": {
    "message": "worker capacity full",
    "type": "overload",
    "code": "capacity_full"
  }
}
```

常见状态码：`400`（参数/JSON 非法或非流式携带 `stream_options`）、`401`（鉴权失败）、`404`（未知模型别名）、`413`（请求体超过 `1 MiB`）、`429`（入口 Handler 满载 `max_handlers_reached`、等待队列满 `queue_full`、禁用排队或 Worker 硬并发满载 `capacity_full`/`remote_capacity_full`）、`500`（内部错误）、`502`（上游响应/流式协议畸形或异常中断）、`503`（Worker 离线/无可用实例 `worker_unavailable`、资源保护或停机拒绝 `service_shutting_down`）、`504`（排队超时 `queue_timeout` 或请求总超时 `request_timeout`）。流式响应提交 `HTTP 200` 后若上游出错，则输出 `data: {"error":{...}}` 并立即终止（不补发 `[DONE]`）。

### 4. 五服务本地观测栈（Docker Compose）

仓库提供 [compose.yaml](compose.yaml) 一键启动 `gateway`、`worker`（Mock）、`prometheus`、`grafana` 与 `jaeger` 五个服务（内部 `/metrics` 端口仅在容器网络内抓取，不发布到宿主机；宿主机发布端口仅绑定 `127.0.0.1`）：

```bash
# 启动五服务栈
docker compose up -d --build

# 入口服务与观测界面：
# - Gateway API:  http://127.0.0.1:8080/v1/chat/completions
# - Prometheus:   http://127.0.0.1:9090
# - Grafana:      http://127.0.0.1:3000（自动加载 InferGate Observability Overview 面板）
# - Jaeger UI:    http://127.0.0.1:16686

# 停止并清理本项目容器与网络
docker compose down
```

本地演示凭据仅用于回环地址演示，禁止用于生产或对外共享环境：Gateway 使用合成 API Key `infergate-demo-synthetic-key-do-not-use-in-prod`；Grafana 管理员为 `admin` / `infergate-demo-admin`，并默认开启匿名 Viewer。

### 5. kind 动态 Worker 与监控/弹性验收（F1/F2/F3，不在默认 CI）

仓库提供 [deploy/kind](deploy/kind/README.md) 固定版本与独立集群脚本：kind `v0.33.0`、kubectl `v1.37.0`、`kindest/node:v1.37.0@sha256:a1ed…`、应用镜像 `infergate:kind-f1-v1`；使用独立集群 `infergate-f1`、独立 kubeconfig `~/.kube/infergate-f1.kubeconfig`、context `kind-infergate-f1` 与 namespace `infergate`，不修改用户默认 kubeconfig 或其他集群。清单包含固定 1 副本 Gateway（本地池 16、每实例容量 4）、1 副本 Mock Worker（容量 4）、仅 EndpointSlice list/watch 的最小 RBAC、ServiceAccount、ClusterIP Service、readiness/liveness、Worker preStop 与 requests/limits。F2 使用同一专用集群、kubeconfig/context；监控 values 与清单在 [deploy/monitoring](deploy/monitoring/)：`monitoring-up.sh` 安装轻量 kube-prometheus-stack（仅 Operator + Prometheus）与 prometheus-adapter、应用 Worker ServiceMonitor 且不启用 HPA，`monitoring-down.sh` 卸载监控；所有监控 Service 为 ClusterIP，Gateway SA 不变，Worker 不挂载 token。GitHub Actions 的 `make check` 不执行这项真实集群实验。

```bash
./deploy/kind/up.sh
./deploy/kind/monitoring-up.sh

# 全部 kubectl 命令显式指定本项目 context
export KUBECONFIG="$HOME/.kube/infergate-f1.kubeconfig"
export CTX=kind-infergate-f1
kubectl --context "$CTX" -n infergate get pods -o wide
kubectl --context "$CTX" -n infergate port-forward --address 127.0.0.1 svc/infergate-gateway 18080:8080
# Gateway 使用 manifests/15-secret.yaml 中的合成演示密钥，Unary/Stream 示例见 deploy/kind/README.md

# HPA 仅 T06/F3 测试时独立启用/移除：
kubectl --context "$CTX" apply -f deploy/monitoring/manifests/20-worker-hpa.yaml
kubectl --context "$CTX" delete -f deploy/monitoring/manifests/20-worker-hpa.yaml

# 实验结束只清理本项目创建的资源
./deploy/kind/monitoring-down.sh
./deploy/kind/down.sh
```

F1 实验步骤、Pod UID 时间线、逐 Pod 执行计数、缩容排空、0 副本恢复、Pod 重建、RBAC 检查与原始数据位置见 [docs/verification/F1.md](docs/verification/F1.md)；F2 版本、逐 Pod 指标、HPA 与清理记录见 [docs/verification/F2.md](docs/verification/F2.md)；F3 固定速率弹性对照步骤、逐 Pod 完成量、HPA 时间线、稳态窗口、缩容恢复与原始数据位置见 [docs/verification/F3.md](docs/verification/F3.md)。

## Makefile 与测试命令

在仓库根目录通过 `mise exec -- make <target>` 运行：

| 目标 | 作用 |
|---|---|
| `make help` | 列出所有可用目标 |
| `make fmt` / `make fmt-check` | 格式化 / 检查手写 Go 源码（排除 `gen/` 与 `bin/`） |
| `make proto-lint` / `make proto-gen` / `make proto-check` | Buf 协议检查、离线重新生成、隔离临时目录一致性比对 |
| `make proto-breaking PROTO_BREAKING_AGAINST='.git#branch=main'` | 对比指定基线检查协议破坏性变更 |
| `make mod-check` / `make vet` | `go mod tidy -diff` 与 `go vet ./...` |
| `make test` / `make race` | `go test -count=1 ./...` 与 `go test -race -count=1 ./...`（集成测试子进程同步启用 `-race`） |
| `make build` | 编译输出 `bin/gateway` 与 `bin/worker` |
| `make check` | 依次执行 `fmt-check`、`proto-lint`、`proto-check`、`mod-check`、`vet`、`test`、`race`、`build` |

并发与真实双进程 TCP 重复测试：

```bash
mise exec -- go test -race -count=20 ./internal/gateway/...
mise exec -- go test -race -count=20 ./internal/workerclient/...
mise exec -- go test -count=10 ./tests/integration/...
```

## CI 检查说明

[.github/workflows/ci.yml](.github/workflows/ci.yml) 在 `pull_request`（`main`）、`push`（`main`）及 `workflow_dispatch` 触发，使用最小权限 `contents: read`，通过 `jdx/mise-action@v5` 按 [mise.toml](mise.toml) 安装统一工具链后直接复用 `make check`。

## 相关文档

- [开发问题记录](docs/ISSUES.md)：收录待处理问题、根因分析与回归用例。
- [B2 真实模型验收记录](docs/verification/B2.md)：记录真实本地 Ollama、远程 DeepSeek 与 Worker 离线故障隔离的脱敏单次验收样本。
- [B3 取消传播专项验收记录](docs/verification/B3.md)：记录本地与远程请求取消、截止时间传播、跨层资源回收矩阵及真实 Ollama 首帧后取消复测样本。
- [C1 调度器与队列验收记录](docs/verification/C1.md)：记录 Gateway 单层有界 FIFO 队列、原子 `local_reserved` 预留、跨池共享实例唤醒与三层背压恢复验收矩阵。
- [D3 可观测性验收记录](docs/verification/D3.md)：记录指标契约、跨进程 OpenTelemetry Trace、Prometheus/Grafana/Jaeger 集成与五服务 Docker Compose 实验证据。
- [D3.1 本地 pprof 验收记录](docs/verification/D3.1.md)：记录按需诊断端口契约、自动化测试、两轮真实本地 CPU/heap/goroutine 采样与 E1 可复用采集分析命令。
- [E1 背压对照实验验收记录](docs/verification/E1.md)：记录 A/B/B′/C 的真实结果与证据边界、HTTP 429 主动拒绝与 HTTP 504 排队超时区分、恢复时间离线判据、原始数据持久化位置与复现命令。
- [F1 EndpointSlice 动态发现与 kind 验收记录](docs/verification/F1.md)：记录发现与排空实现、固定版本、Pod UID 时间线、逐 Pod 执行证据、4→2→1 排空、0 副本快速 503 与恢复、Pod 重建、RBAC、清理及证据边界。
- [Kind 实验集群部署说明](deploy/kind/README.md)：F1/F2 部署资产、版本校验和、快速启动、访问、HPA 与清理命令。
- [F2 自定义指标与 HPA 验收记录](docs/verification/F2.md)：记录 ServiceMonitor/targetPort 取舍、Adapter 规则与 APIService 版本、逐 Pod 指标、HPA 读数、传播/收敛数据、清理修复及限制。
- [F3 固定副本与 Worker HPA 对照实验记录](docs/verification/F3.md)：记录 14 RPS × 240s 的 A/B 全程/过渡/稳态结果、HPA 1→4→1 时间线、逐 Pod 完成量、排队桶估算、过渡失败、排空/缩容/恢复、证据边界与清理校验。
- [项目手册](docs/InferGate-Handbook.md)：整体架构、设计取舍与实验说明。
- [技术规格](docs/SPEC.md)：A1–F2 契约、HTTP/gRPC 协议、调度规格与 Kubernetes 验收要求。
- [开发路线](docs/ROADMAP.md)：春招版三个 Sprint 与历史验收记录。
- [协作约定](AGENTS.md)：本地 Git 自动化提交、Go 中文注释规范、审查分级与完成标准。
- [Gemini 入口](GEMINI.md)：主开发流程与交审格式。
