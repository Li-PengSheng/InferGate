# InferGate

[![CI](https://github.com/Li-PengSheng/InferGate/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Li-PengSheng/InferGate/actions/workflows/ci.yml)

InferGate 是用 Go 实现的推理网关与 gRPC Worker，对外提供 OpenAI 兼容的 `POST /v1/chat/completions` 接口子集，支持普通 JSON 与 SSE 流式响应。

Gateway 统一管理请求排队、容量预留、超时与取消，通过 gRPC 调用本地 Mock/Ollama Worker，或通过 HTTP 访问远程 OpenAI 兼容模型；Worker 负责独立的本地并发限制与可选的 GPU 显存保护。

## 问题背景

模型推理通常耗时较长，而单个 Worker 的并发与显存容量有限。若请求在网关或 Worker 内无界等待，会放大连接与内存占用，并使超时后的工作继续消耗资源；客户端断开后若取消不能传到后端，Worker 仍会继续执行无效请求。GPU 显存压力与普通并发上限也是不同的准入维度：瞬时满载可以排队或快速拒绝，而显存保护触发时应停止派发新请求。Kubernetes 扩缩时还需处理实例发现、停止新派发、已有请求排空和连接关闭。

## 系统架构

```mermaid
flowchart TD
    C[Client] -->|HTTP / SSE| G[Gateway]
    G --> Q[Scheduler<br/>按模型池单层有界 FIFO 与容量预留]
    Q -->|远程池 HTTP| R[OpenAI 兼容远程 API]
    Q -->|本地 / 模拟池 gRPC| W[Worker]
    W --> ADM[本地即时准入<br/>接受或快速拒绝]
    ADM --> M[Mock 执行器]
    ADM --> O[Ollama 执行器]
    O -.->|可选启用显存保护| GPU[GPU Guard<br/>90% / 85% 迟滞与样本过期]
    GPU -->|提供准入状态| ADM

    STATIC[静态 Worker 配置] --> REG[Gateway Worker Registry]
    ES[EndpointSlice<br/>仅 kubernetes 模式] --> REG
    REG -.->|实例、健康与复用 ClientConn| Q

    W -.->|每 Pod /metrics| PROM[Prometheus / Adapter]
    PROM -.-> HPA[HPA]
    HPA -.->|仅扩缩 Mock Worker| W
```

- 只有 Gateway 排队；Worker 立即准入或拒绝，不维护第二层等待队列。
- 远程池通过 HTTP 直连独立上游，不依赖 Worker 健康；本地池与 Mock 池通过 gRPC 访问 Worker。
- GPU Guard 只适用于显式启用保护且使用 Ollama 后端的 Worker，由 GPU Guard 向 Worker 本地准入提供显存状态；Mock 与未启用保护的 CPU 路径不依赖 NVIDIA 驱动。
- EndpointSlice 动态发现、Prometheus/Adapter 与 HPA 是可选 Kubernetes 路径；local/Compose 演示不要求这些组件。HPA 实验只扩缩 Mock Worker。
- Gateway 为单副本容量边界，当前不提供多 Gateway 全局配额或高可用。

## 核心设计

- **有界 FIFO 与容量预留**：业务请求依次经过静态 Bearer 鉴权、非阻塞 Handler 入口限流、请求体限制与读取、参数解析与模型映射，随后向调度器提交排队与容量预留申请。每个模型池维护单层有界 FIFO；入口 Handler 限制约束活跃 HTTP 处理器数量，调度器中的池并发与实例 `local_reserved` 约束后端执行容量，两者职责独立，检查与预留在同一临界区完成。
- **超时、取消与释放**：请求从 HTTP 入口锚定端到端截止时间，同时受排队上限约束；排队取消不会触碰后端。HTTP 请求上下文始终传播到 gRPC 与后端执行器，Gateway Lease 与 Worker `Admission` 各自保留唯一释放路径。
- **实例与连接**：每个 Worker 实例复用长期 `grpc.ClientConn`，按健康探测结果开放接流；请求严格按调度器授予的 `Lease.InstanceID()` 派发，可用性故障时先停止该实例新派发再在限时预算内排空，不跨节点重放。`active_requests` 仅用于监控对账，调度只依据 `local_reserved`。
- **SSE 状态机**：流式响应在首个合法事件前失败时返回统一 JSON 错误；收到唯一合法 `FinalChunk` 后等待正常 `EOF`，再输出终止帧与唯一 `[DONE]`。已提交响应后失败通过有界错误帧结束，不补发成功 `[DONE]`；单帧大小与单次下游写入均受限。
- **显存保护**：启用保护的 Ollama Worker 依据显存采样进行准入：使用率 `>=90%` 暂停新派发，`<=85%` 恢复，中间保持原状态。采样失败或非法样本不刷新最近有效采样时间，也不覆盖已有暂停状态；无首个有效样本或有效样本超过 5 秒视为 `STALE` 并停止新派发，最近有效样本仍新鲜时继续按其状态判断。在途请求不中断，保护降低 OOM 风险但不保证避免 OOM。
- **Kubernetes 发现与扩缩**：Gateway 使用 EndpointSlice SharedInformer 发现就绪 Pod，按 Pod UID 聚合与去重并保守处理 terminating、未就绪和地址冲突；Gateway Deployment 以 `/readyz` 作为 readiness、`/healthz` 作为 liveness，Worker 通过 readiness、`worker drain` preStop 与有界 `GracefulStop` 排空。HPA 依据每 Pod 即时 `mock_worker_active_requests` Gauge 扩缩 Mock Worker。

## 快速开始

### Docker Compose（最短 Mock 演示）

需要 Docker Engine 与 Compose 插件；默认 Mock 路径无需 GPU、NVIDIA 驱动或远程 API Key。仓库的 [compose.yaml](compose.yaml) 会启动 Gateway、Mock Worker、Prometheus、Grafana 与 Jaeger，所有宿主机端口仅绑定 `127.0.0.1`。

`GET /healthz` 只表示 Gateway 进程存活，`GET /readyz` 表示 Gateway 配置加载完毕、调度器已启动且未进入排空；两者都不代表 Worker 已完成初始健康探测，本地推理请求仍需等待 Gateway 完成对 Worker 的连续两次健康确认后再发送。

```bash
docker compose up -d --build

# Gateway 存活检查（不代表 Worker 初始健康探测已完成）
curl -i http://127.0.0.1:8080/healthz

# 非流式 Unary（合成演示密钥仅用于本地回环演示）
curl -sS -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H 'Authorization: Bearer infergate-demo-synthetic-key-do-not-use-in-prod' \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"你好，InferGate"}],"max_tokens":64}'

# 流式 SSE
curl -sSN -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H 'Authorization: Bearer infergate-demo-synthetic-key-do-not-use-in-prod' \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"你好，InferGate"}],"max_tokens":64,"stream":true}'
```

本地观测界面：Prometheus `http://127.0.0.1:9090`、Grafana `http://127.0.0.1:3000`（合成演示管理员 `admin` / `infergate-demo-admin`）、Jaeger `http://127.0.0.1:16686`。这些演示凭据不得复用于其他环境。

在日常演示或截图前，可运行本地演示流量脚本（仅使用 Python 3 标准库，约 5 分钟，仅访问回环 Gateway）：

```bash
python3 tools/demo.py
# 约 15 秒的快速功能验证
python3 tools/demo.py --quick
```

运行后在 Grafana 查看时建议选择最近 5～15 分钟时间范围；当前 Mock 模式不提供真实 GPU 显存数据。

### 停止与清理

```bash
# 停止并清理本项目容器与网络
docker compose down
```

### 本地二进制开发

项目使用 [mise.toml](mise.toml) 固定 Go、Buf 与 Protobuf 生成插件版本（仓库根目录执行）：

```bash
mise install
mise exec -- make build

# 终端 1：Worker（默认管理 HTTP :9091，内部 gRPC :50051）
INFERGATE_WORKER_MOCK_DELAY=100ms ./bin/worker

# 终端 2：Gateway（默认 HTTP :8080，连接 127.0.0.1:50051）
INFERGATE_GATEWAY_API_KEY="infergate-demo-synthetic-key-do-not-use-in-prod" ./bin/gateway
```

本地服务提供与上面相同的 `/healthz`、`/readyz` 与 `/v1/chat/completions` 路径，并复用同一合成演示密钥；`/readyz` 就绪不等同于 Worker 已可接流，启动后同样需要等待 Worker 初始健康探测完成再发送推理请求。Kubernetes 动态 Worker、监控与 HPA 的部署及清理入口见 [deploy/kind/README.md](deploy/kind/README.md)；完整环境变量、校验规则与协议细节见 [docs/SPEC.md](docs/SPEC.md)。

## 实验结果

### 本地演示：过载与恢复（Mock）

**Grafana · 过载与恢复**　运行 `python3 tools/demo.py` 时，Mock Worker 并发上限为 2，执行延迟为 300 ms。流量升至 12 RPS 后，Gateway 队列达到 4 个请求的上限，开始返回 `429 queue_full`。本次演示的终端统计显示，过载阶段 720 次请求中 402 次成功、318 次被拒绝。降至 3 RPS 后，队列清空，恢复阶段 180 次请求全部成功。

[![Grafana 展示成功与拒绝速率、队列深度、在途请求及 Worker 活跃请求数](docs/assets/grafana-backpressure.png)](docs/assets/grafana-backpressure.png)

**Jaeger · 单次请求耗时**　另一次六并发演示中，Trace `dd9afde…` 总耗时 906.74 ms，其中调度等待占 604.50 ms，约为总耗时的三分之二。随后 302.11 ms 的 gRPC 调用已包含 Worker 的 300.94 ms 执行时间。

[![Jaeger 跨服务追踪，Gateway 等待调度后通过 gRPC 调用 Mock Worker](docs/assets/jaeger-trace.png)](docs/assets/jaeger-trace.png)

### E1 背压对照（隔离 Mock）

固定执行容量与相同到达轨迹，对比直接并发（A）、大容量有界队列（B，256）、等待时间限制补充对照（B′，512）与小容量有界队列及等待超时（C，16）。A/B/C 为三轮中位数，B′ 为后续独立补充实验的结果：

| 组 | QueueCapacity | 主要拒绝/超时 | 过载成功% | 突发成功% | 突发成功 P95 | 排队 P95（桶上界） |
|---|---:|---|---:|---:|---:|---:|
| A | 0 | 429 `capacity_full` 4,004 | 57.33 | 30.57 | 21.7 ms | N/A |
| B | 256 | 504 `queue_timeout` 3,165；429 `queue_full` 435 | 65.51 | 31.8 | 521.1 ms | 1 s |
| B′ | 512 | 504 `queue_timeout` 3,594；429 `queue_full` 0 | 65.6 | 31.83 | 521.0 ms | 1 s |
| C | 16 | 429 `queue_full` 3,672 | 63.84 | 31.83 | 105.2 ms | 0.1 s |

B=256 在突发阶段实际出现 `queue_full`，不能视为纯等待时间策略；B′=512 使用不同时间与代码版本，作为独立补充实验只作描述性对比，不与原 A/B/C 视为同一批次。在已有突发实验中，C 与 B′ 的成功比例中位数均为 31.83%，成功请求 P95 分别为 105.2ms 和 521.0ms；C 以小队列等待与 `queue_full` 并存，B′ 未出现 `queue_full` 但队列等待更久。上述结果不预设完整背压在所有指标上最优，也不宣称严格因果关系或最优队列容量。排队 P95 为 histogram 桶上界估算，不是精确分位数。完整数据、拒绝与超时区分、恢复分析及局限见 [docs/verification/E1.md](docs/verification/E1.md)。

### F3 固定单 Worker 与 Worker HPA（Kind + Mock）

14 RPS × 240s（3,360 个合法 Unary 请求）对比固定单 Worker（A）与启用 HPA 的 Worker Deployment（B）：

| 区间 | 组 | 成功（按发起） | HTTP 504 `queue_timeout` | 成功吞吐（按完成） |
|---|---|---:|---:|---:|
| 全程 240s | A | 968 / 3,360 | 2,392 | 3.983 req/s |
| 全程 240s | B | 3,171 / 3,360 | 189（全部在过渡期） | 13.154 req/s |
| 稳态 [53.757s, 240s) | A | 744 / 2,607 | 1,863 | 3.995 req/s |
| 稳态 [53.757s, 240s) | B | 2,607 / 2,607 | 0 | 14.009 req/s |

![HPA 目标副本数随时间变化及相同稳态窗口的成功吞吐对比](docs/assets/hpa-scaling.svg)

B 实际观测到 `1→2→3→4→1`：过渡期 753 个请求中 189 个 504（25.10%），全程总失败率 5.625%，过渡失败未从全程数据剔除；稳态窗口内无失败，稳态成功吞吐相对 A 的描述性比值约 3.51 倍。该结果只说明单轮确定性 Mock 下反应式 HPA 的效果与过渡代价，不代表真实 GPU 推理提升、生产容量规划或统计显著结论。完整时间线、逐 Pod 完成量、排队口径与证据边界见 [docs/verification/F3.md](docs/verification/F3.md)。

### D1 GPU 显存保护

在 Colab Tesla T4 上运行 Ollama 与 Qwen2.5:1.5B（Q4_K_M）。用 PyTorch 分块占用和释放显存，观察 Worker 按 NVML 读数暂停与恢复准入。显存回落到 88.09% 时，新请求仍返回 `503 gpu_guard`。

![真实 GPU 准入实验，显存占比从 10.95% 升至 91.60%，回落到 88.09% 时保持暂停，80.27% 时恢复](docs/assets/gpu-guard-hysteresis.svg)

同一设备上，NVML 与 `nvidia-smi` 的采样耗时分别为 0.650 和 21.715 ms/op（各 5 次）。两者报告的已用显存存在差异，详见 [D1 真机记录](docs/verification/D1.md)。

## 项目结构

- **进程与协议**：[Gateway](cmd/gateway)、[Worker](cmd/worker)、[Protobuf](api/proto)、[生成代码](gen)。
- **请求路径**：[HTTP 接入](internal/gateway) → [调度](internal/scheduler) → [实例注册](internal/workerregistry) → [gRPC 客户端](internal/workerclient) → [gRPC 服务](internal/grpcserver) → [准入](internal/worker)与[显存保护](internal/gpuguard) → [执行器](internal/backend)。
- **运行环境**：[配置](internal/config)、[HTTP 生命周期](internal/httpserver)、[服务发现](internal/k8sdiscovery)、[可观测性](internal/observability)、[Compose](compose.yaml)、[镜像构建](Dockerfile)、[部署清单](deploy)。
- **验证**：[测试](tests)、[演示与负载工具](tools)、[实验记录](docs/verification)、[CI](.github/workflows/ci.yml)。

## 测试与开发

```bash
# 与 CI 相同的完整本地检查
mise exec -- make check

# 日常快速单元与契约测试（跳过真实双进程集成测试）
mise exec -- make test-fast

# 可选快速竞态回归
mise exec -- make race-fast
```

`make check` 依次包含 Go 格式检查、`buf lint`、生成物一致性、`go mod tidy -diff`、`go vet`、全部测试、`-race` 全部测试与两个二进制构建。测试默认离线：集成测试会启动真实 Gateway 与 Worker 进程并通过本机 TCP 通信，但上游 Ollama、远程 API 与真实 GPU 实验不在默认 CI 中。Kubernetes 实验需显式执行 [deploy/kind/README.md](deploy/kind/README.md) 中的脚本与清单。

## 已知限制

- 单 Gateway 是当前容量边界，不提供多网关全局配额、跨节点高可用或自动重试/跨提供方切换。
- 仅实现 `POST /v1/chat/completions` 的部分 OpenAI 兼容子集，不支持完整 OpenAI API、多候选或内置工具执行。
- Kubernetes HPA 与扩缩验收使用 Mock Worker；不能外推到 GPU、Ollama 或真实远程 API。
- GPU 实验仅覆盖单卡、小模型与外部显存占位。采样过期和在途请求保护由离线测试覆盖。
- OpenTelemetry 根 Span 目前尚未覆盖 HTTP 入口鉴权、入口限流与请求解析阶段的早期拒绝路径，详见 [docs/ISSUES.md](docs/ISSUES.md) 的 R1-05。

## 文档

- [技术规格](docs/SPEC.md)：配置、协议、调度、可观测性与 Kubernetes 行为契约。
- [架构与设计手册](docs/InferGate-Handbook.md)：请求路径、资源归属、实例生命周期与设计取舍。
- [开发路线](docs/ROADMAP.md)：任务编号、历史验收记录与验收依据。
- [开发问题记录](docs/ISSUES.md)：缺陷、测试陷阱、根因与回归说明。
- [验收记录目录](docs/verification/)：B2、B3、C1、C2/C4、D1、D2、D3、D3.1、E1、F1、F2 与 F3 的历史实验与证据边界。
- [Kind 部署说明](deploy/kind/README.md)：固定版本、独立集群/namespace/context、F1/F2/F3 实验入口与清理。
