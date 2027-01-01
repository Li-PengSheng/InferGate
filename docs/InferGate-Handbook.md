# InferGate 架构与设计手册

InferGate 用 Go 实现推理网关 Gateway 与 gRPC Worker。本文说明系统职责、请求路径、资源归属和关键设计取舍；具体行为契约以 [SPEC](SPEC.md) 为准，任务进度与历史验收见 [ROADMAP](ROADMAP.md)，问题与测试陷阱见 [ISSUES](ISSUES.md)。

## 职责与边界

- **Gateway**：对外暴露 `POST /v1/chat/completions`、`GET /healthz` 与 `GET /readyz`，负责静态 Bearer 鉴权、请求体限制与解析、模型别名映射、每模型池单层有界 FIFO 排队、容量预留、远程 OpenAI 兼容 HTTP 直连、本地 Worker gRPC 调用与 SSE 输出；同时提供内部 `/metrics`、可选 OTel Trace 与按需 pprof。`/healthz` 只表示进程存活，`/readyz` 表示配置加载完毕、调度器已启动且未进入排空，不依赖 Worker 健康或池容量。
- **Worker**：提供 `Generate`、`GenerateStream`、`GetStatus` 与标准 gRPC Health，执行本地即时准入（不排队），运行 Mock 或 Ollama 执行器，并在显式启用时执行 GPU 显存保护；管理端口提供 `/healthz`、`/readyz`、`/metrics` 与仅接受回环请求的 `/drain`。Worker `/readyz` 依据本地 `accepting_requests`：瞬时满载仍为 200，排空、GPU 保护暂停或样本过期时为 503。
- **单一排队点**：只有 Gateway 排队，Worker 立即接受或拒绝。远程池通过 HTTP 直连独立上游，不依赖 Worker 健康；本地池与 Mock 池通过 gRPC 访问 Worker。基准与分析工具（`tools/`）不是常驻服务。
- **容量边界**：v1 为单 Gateway，不承诺多 Gateway 全局配额、高可用或跨提供方自动切换。

## 一次请求路径

```mermaid
flowchart TD
    A[HTTP 客户端] --> B[Gateway 入口<br/>Request ID、超时预算、鉴权与解析]
    B --> C[按模型池 FIFO 等待与容量预留]
    C -->|本地 / 模拟池| D[gRPC Worker]
    D --> F[Worker 本地准入]
    F --> G[Mock 或 Ollama]
    C -->|远程池| E[OpenAI 兼容远程 API]
    G --> H[Gateway 普通响应或 SSE]
    E --> H
```

1. **HTTP 入口**：生成唯一 `X-Request-ID` 并锚定端到端截止时间；`/healthz` 与 `/readyz` 免鉴权、免入口限流、不入调度队列，业务请求依次经过静态 Bearer 鉴权、非阻塞入口 Handler 限流、`1 MiB` 请求体与读超时约束、UTF-8 与严格 JSON 解析、模型别名映射及每池 `max_tokens` 解析。
2. **调度等待**：请求提交到目标池的调度循环；池容量与实例 `local_reserved` 可在队列满或满载时快速拒绝。只有取得原子预留的 `Lease` 后才执行后端调用，等待期间不占执行名额。
3. **后端执行**：远程池直接复用共享 HTTP 客户端与 Transport；本地池按 `Lease.InstanceID()` 解析对应实例的长期 `grpc.ClientConn` 并调用 Worker。Worker 在自己的硬并发上限内立即准入，再交给 Mock/Ollama 执行器；GPU Guard 启用时在准入前复核本地显存状态。
4. **响应交付**：非流式响应转换为 OpenAI 兼容 JSON 信封；流式请求由 Gateway 唯一串行 SSE 状态机输出增量、终止帧、可选 usage 与 `[DONE]`，首帧前错误返回统一 JSON 错误，已提交后错误不补发成功 `[DONE]`。

以本地池与单个 Worker 均允许 4 个并发、队列长度 16 为例：入口仍有余量且后端持续阻塞时，4 个请求执行、16 个等待，第 21 个请求被快速拒绝。执行请求结束后队首可立即取得名额；取消排队请求不会进入 Worker。

| 位置 | 负责什么 | 排障时查看 |
|---|---|---|
| `cmd/gateway`、`cmd/worker` | 配置加载、依赖装配、启动与停机 | 启动参数、退出顺序、资源回收 |
| `internal/gateway` | 解析、鉴权、入口限制、SSE 与错误映射 | 截止时间、首帧边界、终态 |
| `internal/scheduler` | 每池 FIFO、预留与 Lease 归还 | 等待数、池在途、实例 `local_reserved` |
| `internal/workerclient`、`internal/workerregistry`、`internal/k8sdiscovery` | 连接复用、探测、实例注册与发现 | 请求实际抵达实例、健康与过期状态 |
| `internal/grpcserver`、`internal/worker`、`internal/backend` | RPC、本地准入、显存保护与执行器 | 活跃请求、响应体关闭、执行退出 |

## 资源归属与取消

- **Gateway Lease**：`Lease` 覆盖完整 Unary 或 SSE 生命周期，建流成功或收到首帧都不提前归还；执行结束时通过唯一幂等释放路径归还池容量与实例预留并唤醒等待者。排队取消不触发上游调用。
- **Worker 准入**：`Admission` 管理本地硬并发名额，只有执行器真正返回后才释放。客户端取消会经 RPC Context 传播到执行器；若传输层已无法发送，执行器仍需退出后归还名额。
- **调度账目**：Gateway 仅依据 `local_reserved` 判断实例余量；`GetStatus.active_requests` 只用于监控对账，瞬时远端满载不会改变 `accepting_requests`，也不会阻止本地任务结束后立即派发下一请求。
- **取消与超时竞争**：调度器在同一临界区复核最新时间、上下文取消、截止时间与可用后端后再递增容量；多个预算同时到期时按先到期预算归类，客户端取消优先。Gateway 与 Worker 各有唯一释放路径，终态、指标结算与容量释放各一次。

## 实例生命周期

- **连接与探测**：每个实例复用唯一长期 `grpc.ClientConn`，承载推理、Health 与 `GetStatus`。探测循环按固定周期刷新，连续两次完整成功后才开放接流；状态或 GPU 样本过期、进程 `worker_id` 变化或真实可用性故障会立即停止派发并使用单调版本防止旧探测结果覆盖新故障。
- **故障隔离**：请求严格发送到调度器预留的实例；遇到真实可用性故障时先于 Lease 释放同步隔离该实例，当前失败请求不重放、不跨节点重试。`CAPACITY_FULL`、参数错误、客户端取消与超时不隔离实例。
- **摘除与关闭**：从可选集合移除实例后保留其解析映射与 `local_reserved` 账目，等待在途 Lease 与旧探测退出后再关闭连接。Registry 持有全部连接生命周期，`Close(ctx)` 使用独立有限预算，预算耗尽时强制回收并返回可识别超时错误。
- **动态发现**：Kubernetes 模式使用 EndpointSlice SharedInformer，等待缓存同步后由唯一协调循环读取全量缓存、按 Pod UID 聚合去重并幂等调用 Registry。回调只发送合并通知，不拨号；同一 UID 出现 terminating、未就绪、地址/端口冲突时保守阻断整个 UID，不同 UID 共享同一 `IP:port` 时也全部阻断。监听支持取消与自动恢复。
- **停机顺序**：Gateway 收到信号后先关闭调度器新准入（`/readyz` 的权威状态立即转为未就绪）并停止 Registry 探测/协调，在预算内排空 HTTP，再关闭远程客户端，等待最后 Lease 后关闭 Worker 连接、调度器与 Tracing；监听可能很快关闭，因此不保证外部一定观察到 503 窗口。Worker 排空时 readiness 失败、Health 置为非服务并拒绝新 RPC，已有请求在共享预算内优雅完成；超时后进入有限强制回收。preStop 通过 `worker drain` 子命令经回环管理端口幂等触发排空。

## 显存保护（GPU Guard）

- 仅对显式启用 `INFERGATE_WORKER_GPU_GUARD_ENABLED=true` 的 Ollama Worker 生效，必须绑定单一 NVIDIA GPU UUID；Mock 与未启用保护的 CPU Ollama 路径无需 NVIDIA 驱动。
- 默认优先通过官方 `go-nvml` 采样，初始化或运行期失败可回退到同 UUID 的 `nvidia-smi`；采样进程有超时与进程组清理，采样器采用单所有者与有界停机模型。
- 高水位 `>=90%` 暂停新派发，低水位 `<=85%` 恢复，中间保持暂停记忆；采样失败或非法样本不刷新有效采样时间，超过 5 秒视为过期。`draining` 优先于 GPU 保护与普通满载，且不可被后续样本恢复逆转。
- 保护只阻止新推理，不中断在途请求，也不能保证完全避免 OOM。真实 NVIDIA 设备上的 NVML 与 `nvidia-smi` 对照、Ollama GPU 推理及高低水位实验仍待硬件验证，详见 [D1 验收记录](verification/D1.md)。

## 设计取舍与原型证据

- 采用**单层有界 FIFO + 执行容量预留**，避免多层队列或已出队异步工作突破并发上限；不引入代理微批、自训推理引擎或 Python 转发层。
- 流式响应同时记录**HTTP 状态与业务流终态**：建流成功不等于推理成功，必须读到合法终止帧与正常 EOF 并完成下游交付。
- 远程池与本地池独立配置凭据、并发与超时，不做自动提供方切换；本地/远程只共享调度预留、DTO 转换与 SSE 状态机。
- 调度器热路径不执行同步入队日志回调，避免慢日志阻塞容量释放、取消回收或停机退出。
- 诊断能力默认关闭（OTel、pprof），启用时只使用独立监听器或进程内指标端口，避免把诊断面暴露到公开业务端口。

| 前身及经验 | 当前设计 | 验证方式 |
|---|---|---|
| [AI Gateway Monitor](https://github.com/Li-PengSheng/ai-gateway-monitor) 已验证 gRPC 流转 SSE，但建流成功不代表推理完成 | 同时记录首内容事件、流终态与 HTTP 状态 | 输出一段后断流，HTTP 仍可能为 200，业务终态必须记为失败 |
| [Distri-Inference-Sidecar](https://github.com/Li-PengSheng/Distri-Inference-Sidecar) 的有界 Channel 无法约束已出队的异步工作 | 先原子预留执行容量再派发 | 阻塞后端并观测等待数与执行峰值 |
| 旧链路中 Go 字节数组经 JSON 编码为 Base64，Python 侧按 UTF-8 解码 | 文本使用明确字符串字段并验证真实网络往返 | 中文、换行与工具参数抵达执行器后语义一致 |
| 旧显存保护仅使用高低阈值，单次状态可能过期 | 绑定设备 UUID、样本新鲜度与 Worker 本地复核 | 回放 84% → 91% → 88% → 85%、无首样本与过期恢复 |
| 旧网关具备自定义 HPA 实验基础 | 只扩实际提供独立处理容量的 Mock Worker | 检查新 Pod 真实接流、完成量与扩缩时间线 |

[旧 Sidecar 实验](https://github.com/Li-PengSheng/Distri-Inference-Sidecar/blob/main/docs/benchmarks.md)记录了代理 HTTP 调用从 501 降至 66、成功请求从 243/500 降至 64/500 的一次探索；其第二轮结果可能受前轮积压影响，不能据此断言微批必然降低性能。当前实现保留模型输出上限与超时校验，以 FIFO 和容量预留作为核心调度机制。

## 可观测性与诊断

- **Prometheus 指标**：使用进程独立 Registry，标签仅包含配置池、操作与有限状态/原因，不使用请求 ID、用户输入或任意模型字符串。Gateway 暴露入口、拒绝、队列、在途、TTFT 与流终态；Worker 暴露活跃请求、Mock 逐 Pod Gauge、准入拒绝、执行耗时与 GPU 状态。
- **OpenTelemetry**：Gateway 与 Worker 使用一致的 W3C TraceContext 传播，过滤标准 Health 与 `GetStatus` 探测高频 Span；流式响应通过首内容事件打点，不为每个 token 创建 Span。当前 Gateway 根 Span 在请求解析之后创建，鉴权、入口限流与解析阶段的早期拒绝未产生根 Span，详见 [ISSUES](ISSUES.md) R1-05。
- **本地诊断**：pprof 默认关闭；启用时使用独立回环监听器与专用 ServeMux，不接入业务路由器，停机时立即关闭连接且不拖延业务排空。
- **实验观测**：Compose 可启动 Prometheus、Grafana 与 Jaeger；详细指标契约和五服务实验见 [D3 记录](verification/D3.md)，本地采样流程见 [D3.1 记录](verification/D3.1.md)。

## Kubernetes 发现与扩缩

- 固定单 Gateway、单副本起步的 Mock Worker；Gateway 通过 EndpointSlice 发现就绪地址，按 Pod UID 区分实例，每个新增就绪 Pod 增加配置的实例容量。终止中或未就绪节点立即停派，旧请求保留计数直至完成。
- Gateway Deployment 使用 `/readyz` readiness 与 `/healthz` liveness；Worker Deployment 使用 `/readyz`、`/healthz`、preStop 排空与 `terminationGracePeriodSeconds`。HPA 使用每 Pod 即时 `mock_worker_active_requests` Gauge，经 Prometheus Adapter 映射为自定义指标，不使用 rate 或长聚合窗口。
- 实验结论仅适用于单控制面、Mock Worker 与固定参数：F1 覆盖发现、排空与缩容，F2 覆盖逐 Pod 指标与 HPA 链路，F3 覆盖固定单 Worker 与 HPA 的 240 秒对照。三者均不宣称真实 GPU 或生产集群性能；详见 [F1](verification/F1.md)、[F2](verification/F2.md)、[F3](verification/F3.md) 与 [deploy/kind/README.md](../deploy/kind/README.md)。

## 文档入口

- [README](../README.md)：项目介绍、快速启动、实验结果摘要与测试入口。
- [SPEC](SPEC.md)：配置、HTTP/gRPC 契约、调度与可观测性规格。
- [ROADMAP](ROADMAP.md)：任务编号、历史验收记录与当前待验项。
- [ISSUES](ISSUES.md)：缺陷、测试陷阱、根因与回归说明。
- [docs/verification/](verification/)：各阶段历史验收与证据边界。
- [deploy/kind/README.md](../deploy/kind/README.md)：Kind 实验集群、监控与 HPA 操作说明。
