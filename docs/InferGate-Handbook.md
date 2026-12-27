# InferGate｜项目说明与工程手册

**v1.0.1 设计基线 · 2026-12-27 · 规划阶段，尚未验收**

InferGate 是用 Go 开发的大模型推理网关。它把客户端的聊天请求分配给远程模型服务或本地推理节点，在模型容量不足时决定哪些请求可以执行、哪些需要等待、哪些应尽快失败。项目最重要的验收问题是：**过载、断流、节点故障和扩缩容发生时，每个请求去了哪里，占用了多少资源，这些资源最终有没有归还？**

本文可独立阅读。放在仓库的 docs/ 目录，作为新会话、开发交接和项目复盘的首读文档。正文给出设计及示例，末尾保留完整执行清单。所有性能数字均为配置、验收目标或明确标出的旧项目数据。没有运行证据时不得视为已实现。

| 阅读目的 | 对应章节 |
|---|---|
| 快速理解定位与取舍 | 01–02 |
| 开发接口、联调 OpsDesk | 03–04 |
| 修改调度器、Worker 或连接池 | 05–06 |
| 定位慢请求、部署 Kubernetes | 07–08 |
| 设计实验、判断是否可发布 | 09–10 |
| 从新会话继续开发 | 11–12 |

## 01 · 项目缘起与范围

[OpsDesk](https://github.com/Li-PengSheng/opsdesk-agent) 的一次工单诊断可能包含多轮模型调用。与此同时，交互式客户端可能正在等待首段回复。两个调用方即使请求数相同，输入长度、输出上限和等待容忍度也可能完全不同。InferGate 将这些差异纳入准入与排队决策。OpsDesk 继续负责业务重试、工具执行、工单状态与诊断质量。网关不执行工具，也不保存对话历史。

### 从两个前身继承什么

| 前身及经验 | v1 决策 | 如何验证 |
|---|---|---|
| [AI Gateway Monitor](https://github.com/Li-PengSheng/ai-gateway-monitor) 已探索 gRPC 流转 SSE，但建流成功不能说明推理完成 | 同时记录首内容、流终态与 HTTP 状态 | 输出一段后断流，HTTP 可为 200，业务必须记失败 |
| [Distri-Inference-Sidecar](https://github.com/Li-PengSheng/Distri-Inference-Sidecar) 的有界 Channel 无法约束已出队的异步工作 | 先预留执行容量再派发 | 阻塞后端并观测等待数和执行峰值 |
| 旧链路中 Go 的字节数组被 JSON 编成 Base64，Python 直接按 UTF-8 解码 | 文本走明确的字符串字段，测试真实网络往返 | 中文、换行、工具参数抵达执行器后语义一致 |
| 旧显存保护使用高低阈值，单次状态可能过期 | 设备绑定、采样新鲜度、Worker 本地复核 | 回放临界值、采样中断和恢复 |
| 旧网关具备自定义 HPA 实验基础 | 只扩实际提供独立处理容量的模拟 Worker | 检查新 Pod 完成数与缩容中断情况 |

### 范围与历史数据

Rust、自研 BPE、Python 转发、代理微批、Iris、Redis、数据库、消息队列、管理后台、多网关共享配额、网关 HPA 均不进入 v1。旧版 [压测报告](https://github.com/Li-PengSheng/Distri-Inference-Sidecar/blob/main/docs/benchmarks.md) 中 501→66 是 Sidecar 到 Python 的 HTTP 调用次数，不能写成 GPU 吞吐提升。

旧实验在当时的 Ollama 环境中将约 500 条请求对应的 HTTP 调用减少约 87%，成功吞吐未提升。整批等待还会让短请求受慢请求影响。因此 v1 逐请求调度，运行时内部如何批处理由模型服务决定。这个结论仅适用于旧实验配置。

## 02 · 部署架构与职责

单仓、单 Go Module、两个独立进程。按模型别名静态选池，每池只有一个 Gateway 等待队列。Gateway 负责调度，Worker 只做即时准入与执行，不设第二层等待队列。

```mermaid
flowchart TD
  C[OpsDesk / Chat / Bench] -->|HTTP + SSE| G[cmd/gateway · Gin]
  G --> Q[按池排队与预留容量]
  Q -->|远程池 HTTP| R[OpenAI 兼容提供方]
  Q -->|本地池和模拟池 gRPC| W[cmd/worker · 并发与显存检查]
  W --> O[Ollama]
  W --> M[Mock 执行器]
```

Gateway 监听 HTTP :8080。Worker 监听内部 gRPC :50051 和管理 HTTP :9091。Mock 与 Ollama 是同一 Worker 二进制的两种启动模式，每个实例只启用一种。Compose 用静态地址，kind 用 EndpointSlice。远程池使用独立 HTTP 并发配置，不依赖 Worker 健康。

| 运行环境 | 后端 | 负责验证 |
|---|---|---|
| 本地 Compose | Mock，可选连接宿主机 Ollama | 并发、流式、真实 GPU 资源保护 |
| 远程联调 | DeepSeek 等兼容端点 | OpsDesk 的工具调用和报告生成 |
| kind 集群 | 单 Gateway，1 至 4 个 Mock 模式 gRPC Worker | Pod 发现、容量变化、HPA 和缩容排空 |

单网关是 v1 的容量边界。kind 采用 Recreate 更新网关，允许升级期间短暂不可用。Worker 自身也硬限制并发。远程和本地模型各自独立配置，禁止请求在不同提供方之间自动切换。没有多网关全局配额、高可用或真实 GPU 自动扩容承诺。

### A1–A4 开发起点与配置入口

在 Debian WSL 中使用项目级 mise，工具链和 Module 路径见 [README](../README.md)。配置采用环境变量覆盖默认值，Gateway 与 Worker 各自独立加载校验。A1/A3/A4 全部环境变量（含 Gateway 必填 `INFERGATE_GATEWAY_API_KEY`、静态 Worker 地址与模型别名映射、输出上限及超时初值，以及 Worker 的 `MockDelay`/`WorkerID`/`ShutdownTimeout`/`int32` 并发容量上界）、确定性 Mock 回显行为以及失败条件统一以 [SPEC 第 1 节](SPEC.md) 为单一权威定义，手册不重复维护完整配置表。

### 代码归属

| 位置（计划） | 维护职责 |
|---|---|
| cmd/gateway、cmd/worker | 配置、依赖装配、启动和退出。cmd/bench 只用于实验 |
| internal/gateway、admission | HTTP 鉴权、输入校验、别名解析、SSE 编码 |
| internal/scheduler | 每池队列、预算、优先级、派发与结算 |
| internal/discovery、router、grpcclient | 实例发现、可用集合、连接复用与路由 |
| internal/grpcserver、worker、resource | RPC 生命周期、本地并发名额、设备与排空 |
| internal/backend | 远程兼容客户端、本地 Ollama、可控 Mock 执行器 |
| internal/metrics、telemetry、config | 两进程共用的指标定义、追踪和配置校验 |
| deployments、tests、docs | 部署清单、集成验收、原始实验索引与决策记录 |

## 03 · 一次请求如何穿过系统

### 本地流式调用

```mermaid
sequenceDiagram
  participant C as 客户端
  participant G as Gateway
  participant W as Worker
  participant M as Ollama
  C->>G: POST chat/completions
  G->>G: 鉴权、排队、预留池与实例容量
  G->>W: GenerateStream 并携带截止时间
  W->>W: 检查本机容量与显存
  W->>M: 发起模型请求
  loop 每个增量
    M-->>W: 内容或工具参数
    W-->>G: delta
    G-->>C: SSE 并 Flush
  end
  alt 正常结束
    M-->>W: 结束原因和可选用量
    W-->>G: final 后正常 EOF
    G-->>C: 结束帧、可选用量、DONE
  else 下游断开
    C--xG: 连接关闭
    G->>W: 取消 RPC
    W->>M: 取消 HTTP 并关闭响应体
  end
  W->>W: 执行退出后释放本地名额
  G->>G: 结算终态并释放网关预留
```

两端独立清理，图中的先后顺序不代表分布式同步屏障。Mock 模式用受上下文控制的计时器替代模型 HTTP 调用。普通请求用 Generate 返回完整结果，仍受同一套并发、排队和超时限制。

### 远程工具调用

1. OpsDesk 传入历史消息和工具定义，Gateway 将客户端模型别名映射到远程池。
2. 取得远程池名额后，Gateway 直接使用提供方凭据发起兼容 HTTP 请求，远程调用不经过 gRPC Worker。
3. 上游返回工具调用。Gateway 保留调用 ID、函数名、参数字符串和终止原因，归还本轮容量。
4. OpsDesk 执行工具，携带原 assistant 调用及对应 tool 消息再次请求。网关为新一轮重新排队，不在工具执行期间占用名额。
5. 评测把字段传输是否正确、工具选择是否合理、最终诊断是否正确分别记录。网关只负责第一项及正常交付。

## 04 · 对外 HTTP 与内部 RPC

### HTTP 行为

- POST /v1/chat/completions 接受 Bearer Key。静态配置将客户端 Key 映射到优先级，使用独立的上游凭据。只向预配置地址发送请求。缺失或无效凭据返回 401。
- 支持 model、messages、tools、max_tokens、stream、stream_options.include_usage。model 必须存在，messages 非空，支持 system、user、assistant、tool，保留 tool_call_id、tool_calls、函数参数字符串和 assistant 的 null content。文本以 UTF-8 JSON 传输。v1 只支持单个候选、文本及函数工具。未支持的功能明确返回 400。限制请求体为 1 MiB，超限返回 413。
- 非流式保留 choices[].message、finish_reason 和可用的 usage。上游使用实际模型名，对外使用配置别名。不得将缺失 usage 填成实测零值。
- 流式按 SSE 事件边界处理 data 和 [DONE]，保留增量 tool_calls 与可选 usage 尾帧。首个合法事件之前检查上游状态并允许返回 JSON 错误。已提交响应后若上游出错，能写时发送 data 携带 error 对象并结束，禁止补发成功 [DONE]。意外 EOF 计入失败。禁止自动重试。逐事件 Flush，限制单事件大小及下游单次写等待时间。
- GET /healthz 返回进程存活。GET /readyz 表示配置加载完毕、调度器已启动且未进入排空。单池忙或暂时无后端不摘除整个网关。GET /metrics 仅内部开放。
- 非流式错误形如 {"error":{"message":"queue full","type":"overload","code":"queue_full"}}。所有响应带 X-Request-ID，由网关生成唯一内部 ID。

| 状态 | 原因 |
|---|---|
| 400 / 404 / 413 | 请求或预算不合法、模型不存在、请求体过大 |
| 429 | 队列满、入口并发达到限额或上游限流 |
| 502 | 上游响应格式错误、上游凭据配置错误 |
| 503 | 无可用实例、资源保护、停止接收 |
| 504 | 排队或执行超时 |
| 500 | 网关内部未预期错误 |

客户端断开只记录 cancelled。上游拒绝时保留有意义的错误类别，不泄露上游响应原文。OpsDesk 负责业务重试。远程联调设置 LLM_BASE_URL 指向网关 /v1，另配网关 Key、模型别名和 openai 模式。先验证一次工具调用、工具回填和最终回复，再执行 15 例评测。评测记录协议成功率与诊断质量两个维度。

### 内部 RPC 契约

源文件为 api/proto/inference/v1/inference.proto，包名 inference.v1，Buf 管理 lint、生成和兼容性检查。下列为服务签名，消息按下表实现。生成物放 gen/inference/v1，禁止手改。

```protobuf
service InferenceService {
  rpc Generate(GenerateRequest) returns (GenerateResponse);
  rpc GenerateStream(GenerateRequest) returns (stream GenerateChunk);
  rpc GetStatus(StatusRequest) returns (StatusResponse);
}
```

| 消息 | 必备语义 |
|---|---|
| GenerateRequest | request_id、model、repeated messages、repeated tools、max_tokens。RPC 方法决定是否流式。文本用 string，Message 区分空串和缺失内容，保留 tool_call_id 和函数调用。函数参数及参数 schema 用 JSON 字符串保存，避免二次转义 |
| GenerateResponse | model、assistant 消息、finish_reason、可选 usage。缺失计数与零值分开 |
| GenerateChunk | oneof delta 或 final。delta 支持 role、content、按 index 标识的工具参数片段。唯一 final 携带 finish_reason 和可选 usage |
| StatusRequest / StatusResponse | 空请求。返回 worker_id、max_concurrency、active_requests、accepting_requests、是否启用显存检测、保护状态、可选显存用量与总量、采样时间。状态刷新与 GPU 采样分别判断过期 |

**字段存在性**：Message 使用 proto3 `optional string content`，Usage 的 prompt_tokens、completion_tokens、total_tokens 均使用 `optional int64`。转换时检查字段是否存在，不单靠 getter 的零值。无文本的 assistant 工具调用在 RPC 中省略 content，对外恢复为 JSON null。显式空串仍为 ""。该约定不区分输入的 null 与字段缺失。缺失的 usage 或计数保持缺失，显式 0 原样保留。

Worker 先读取模型终止原因与可选 usage，再发送 final。Gateway 收到 final 后等正常 EOF 才输出 finish_reason、按需输出 usage 并发送 [DONE]。缺 final、重复 final、final 后再发 delta 均为协议错误。禁止把 Stream 创建成功当作推理成功。Worker 的 Send 与模型读取串行，Gateway 的 Recv 与 SSE 写入串行，写失败立即取消 RPC。

| Worker Status | Gateway 处理（尚未提交 HTTP 时） |
|---|---|
| InvalidArgument / NotFound | 400 / 404 |
| ResourceExhausted | google.rpc.ErrorInfo.reason 为 CAPACITY_FULL 时 429，GPU_GUARD 或 GPU_STALE 时 503，未知原因默认 503 |
| Unavailable / DeadlineExceeded | 503 / 504 |
| Internal / DataLoss | 500 / 502 |
| Canceled | 调用方已断开时只记取消，本网关截止时间到记 504，其他异常中断记 502 |

所有失败使用 gRPC 非 OK 状态，禁止依赖错误字符串匹配。Worker 满载不进入故障隔离。业务请求不重放。HTTP Request Context 派生 RPC deadline，Worker 从 RPC Context 派生 Ollama HTTP 请求或 Mock 计时器。两端各自归还本地名额，Gateway 取消不能代替 Worker 完成回收。

### 可用于验收的聊天示例

以下请求在 A4 及对应后端就绪后使用。示例别名 mock-chat 需在配置中绑定模拟池。先注入网关测试密钥，切勿把提供方密钥放在客户端。

```bash
curl -N http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer ${INFERGATE_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"mock-chat","messages":[{"role":"user","content":"用一句话解释排队。"}],"max_tokens":64,"stream":true,"stream_options":{"include_usage":true}}'
```

流式验收需完成 B1。下例为合法帧序列的精简示意，具体 ID、时间、内容和计数由测试夹具决定。

```text
data: {"choices":[{"index":0,"delta":{"content":"等待可用容量。"},"finish_reason":null}]}

data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}

data: [DONE]

```

工具回填的第二次请求应包含如下关联关系。工具结果是合成样例。

```json
{
  "model": "ops-chat",
  "messages": [
    {"role":"user","content":"检查 api 服务状态"},
    {"role":"assistant","content":null,"tool_calls":[{"id":"call_7","type":"function","function":{"name":"get_status","arguments":"{\"service\":\"api\"}"}}]},
    {"role":"tool","tool_call_id":"call_7","content":"healthy"}
  ],
  "stream": false
}
```

## 05 · 调度、预算与请求所有权

入口先限制活跃 Handler，拒绝时不等待名额。每池由一个调度循环串行维护队列、任务归属及容量。仅在原子预留成功后启动执行任务。容量未就绪时禁止通过新建 goroutine 等待后端。每个请求使用独立取消上下文，流式和非流式共享生命周期。

    Received → Queued → Running → [Streaming] → Completed
    Received → Rejected
    Queued → Cancelled / Expired
    Running / Streaming → Failed / Cancelled / Expired

- 队列长度 Q ≤ Qmax。每个实例运行数 Ri ≤ Ci。每池运行总数 ≤ min(池上限, 可派发实例容量之和)，该条件在每次新增派发时检查。摘除或降容后保留旧任务账目，禁止超额增派，不抢占执行中的请求。
- 每池配置 `default_max_tokens` 和 `max_output_tokens`，启动时校验 0 < 默认值 ≤ 上限。默认值初设为 OpsDesk 2048、普通本地聊天 1024、Mock 512。上限按目标模型设置。仅当客户端省略字段时使用默认值。显式值须为不超过池上限的正整数，否则返回 400，不静默截断。无论是否开启预算，Gateway 仅解析一次生效值，预留、RPC 和实际模型请求保持一致。
- 开启预算后，运行任务预留之和 ≤ B。估算值 W = ceil(规范化 messages 与 tools 的 UTF-8 字节数 / 3) + max_tokens，其中 max_tokens 为最终生效值。正整数校验，W > B 直接拒绝。该公式仅作可复现的工作量估算，不承诺精确 Token 计数、显存预测或模型上下文校验。
- A 组为 FIFO，仅限制并发。B 组在 A 上增加预算。C 组在 B 上启用普通和高优先级两队列。每队内部 FIFO，普通队首等待达到 2 秒后先于高优先级，选定队首若预算不足即等待。无插队填空，取消或过期任务即时清理。持续到达高优先级时测试已提升任务能获得下一次足够的空闲容量。
- 请求预算从入口计时，取调用上下文和网关配置中较早的截止时间。OpsDesk 联调池初值总超时 14 秒、最长排队 2 秒，其他池单独配置。HTTP 客户端超时不自动传递到服务端，须监听连接取消。
- 取消和派发竞争时再次检查 ctx。排队取消不触发上游。执行取消关闭上游响应体，执行协程退出后统一归还容量。终态、指标结算、释放各一次。远端实际停止计算须另行观测。
- SIGTERM 先置未就绪，拒绝新请求，未派发任务返回 503，在途任务限时排空，超时取消并等待退出。进程排空预算小于 Pod 终止宽限期。

### 手算一次派发

示例池上限 4，预算 B 为 4096。现有两个请求共预留 3000。队首输入规范化后 2400 字节，输出上限 512，预留工作量为 800 + 512 = 1312。虽然还有两个并发位置，剩余预算只有 1096，因此队首等待，后面的短请求也不跳过。若一个请求释放 1000，剩余预算变成 2096，队首即可参与派发。若队首单独就超过 4096，应在准入时拒绝。

**实验注意**：OpsDesk 样例池的最长排队时间与老化阈值同为 2 秒，不能用它验证老化收益。调度对照实验用单独的 Mock 池，所有组的排队上限一致且显著长于 2 秒。临界点先检查取消与过期，再考虑提升优先级。

| 竞态 | 正确结果 | 验收信号 |
|---|---|---|
| 取消发生在入队之后 | 移除或跳过任务 | 执行器未收到请求 |
| 预留与取消同时发生 | 若已预留则结算一次 | 没有负数或遗留配额 |
| 网关快照显示可用，Worker 已满 | Worker 快速拒绝，网关释放预留 | 无第二层积压，无重放 |
| 客户端读得很慢 | 有界等待，超时中止上游 | 内存不持续随流长度增长 |
| 流已经输出又失败 | 不补成功 DONE | 业务失败数增加一次 |
| 摘除节点仍有旧任务 | 停止新增并保留旧账 | 旧请求结束后关闭连接 |

## 06 · 服务发现、资源保护与停机

只在同一池内按最少在途数选取健康、有余量的实例，平局轮转。接到可用性故障后隔离实例，连续两次健康探测成功后恢复，当前请求不做重放。没有健康节点快速返回 503，全部健康节点繁忙则排队。
 
### Worker 注册与连接

每个实例复用一个 grpc.ClientConn，关联稳定实例 ID，集群使用 Pod UID。连接建立后检查标准 gRPC Health 及 GetStatus，每秒刷新，连续两次正常后接流，超过 5 秒无有效状态则停派。

**单网关调度规则**：每个 Worker 的占用只看 Gateway 的 `local_reserved`。按此值做最少在途排序，并在同一调度循环或临界区内检查实例上限、池上限与工作量预算并预留。多个池若共享同一实例，实例账目必须共享。释放后立即重新评估等待任务，无需等待下一次轮询。

- GetStatus 的 `max_concurrency` 提供实例上限。`active_requests` 仅用于监控与对账，禁止参与排序、扣减名额、覆盖本地计数或阻止派发。持续偏差结合采样时间、取消与执行退出记录排查，单个差值不能证明泄漏。
- `accepting_requests` 只表示执行器就绪且未排空、未触发资源保护。瞬时满载时仍为 true，Health 和 readiness 保持正常。Worker 在执行前独立检查真实并发，竞争失败返回 CAPACITY_FULL，不隔离实例。
- 回归场景：容量 4，远端快照为 4，本地四个任务已结束且预留归零。保持快照不变，下一请求必须在刷新前派发。此时若 Worker 实际仍满，由 Worker 拒绝。

满载仍然健康，不能因瞬时繁忙从服务发现中摘除。默认禁用主动空闲 ping，若调优则客户端间隔不得小于服务端允许的最小值，双方明确空闲许可。
 
Ollama Worker 显式绑定 GPU UUID，使用 Go NVML Reader 和可注入的假 Reader。显存占比 ≥90% 暂停新派发，≤85% 恢复，中间保持原状态。每秒采样，启用保护后无首个有效样本或样本超过 5 秒视为不可用。Gateway 按状态快照做预筛，Worker 执行前按最新本地样本复核。远程和 Mock 池不读取宿主 GPU。保护只是准入策略，不能保证避免 OOM。

### 三类状态分开判断

- Kubernetes 就绪与终止状态决定实例是否可进入候选集。相同地址被新 Pod 复用时，以 UID 区分两代连接和账目。
- gRPC Health 与状态新鲜度决定能否信任该执行节点。状态刷新成功不代表设备采样仍然有效。
- 瞬时容量决定当前能否派发。活动数达到上限时保持健康并继续上报指标。若因 GPU 保护或排空不再接受请求，不能把它计入可派发容量。

## 07 · 指标、追踪与排障

Prometheus 按配置中的池、操作、有限状态和原因分类。禁用请求 ID、用户输入和任意模型字符串作标签。OTel 从 HTTP 入口覆盖调度等待、上游请求、首内容事件及结束。Grafana 展示以下各项。

| 指标 | 口径 |
|---|---|
| queue_depth / inflight / reserved_work | 排队数、运行数、预留工作量 |
| queue_wait_seconds | 入队至派发或出队，按结果区分 |
| ttft_seconds | 入口至第一个非空文本增量，不含角色帧。纯工具流另记首工具增量 |
| stream_outcomes_total | completed、cancelled、expired、failed，与 HTTP 状态分开 |
| output_tokens_total | 仅累计上游提供的实际 usage |
| tpot_seconds | 仅对有实际输出数 N>1 的成功纯文本流，用末内容与首内容时间差除以 N−1，注明为分块观测估计 |
| gpu_memory_ratio / gpu_sample_age_seconds | 本地显存占比及样本年龄 |
 
Gateway 与 Worker 使用 otelgrpc 和一致的 TraceContext 传播配置。分别统计 RPC 建流、首个有效内容和整个 Recv 生命周期，成功必须读到合法终帧和正常 EOF。Worker 暴露活跃执行数、过载拒绝、显存保护和执行耗时。验收时同一条 Trace 能串联入口、排队、gRPC Client、Server 与执行器。

### 排查顺序

| 现象 | 先看什么 | 再做什么 |
|---|---|---|
| 首内容慢 | queue_wait 与首内容事件时间 | 区分入队等待、Worker 执行和下游写入。TTFT 已含排队，不能重复相加 |
| HTTP 200 但用户收到半段回复 | stream_outcomes_total 与 RPC 终态 | 对照 final、EOF、客户端断开和写超时 |
| 取消后系统仍满 | Gateway 预留与 Worker active | 检查取消是否传到执行器，远端计算是否真的停止 |
| 新 Pod 空闲 | EndpointSlice、Health、GetStatus | 检查 UID、连接池、状态过期和总容量上限 |
| 无负载仍不缩容 | 每 Pod 指标是否为零、HPA 事件 | 区分指标缺失与稳定窗口尚未结束 |

## 08 · Kubernetes 部署与扩缩容

kind + kube-prometheus-stack + ServiceMonitor + prometheus-adapter + autoscaling/v2。固定一个 Gateway，不配置 Gateway HPA。仅对 mock-llm-worker Deployment 扩缩。每 Pod 独立处理 4 个并发请求，网关池上限 16。HPA 实验关闭工作量预算，避免另一个限额掩盖容量变化。

1. Prometheus 每 5 秒抓取一次。Adapter 按 namespace、pod 返回即时 Gauge，不用 rate 或 3 分钟聚合窗口。Worker 暴露 mock_worker_active_requests Gauge，空闲时仍输出 0。每个 Worker Pod 由 ServiceMonitor 单独抓取，Adapter 映射 namespace 和 pod，按 Pod 返回唯一值。用 custom.metrics.k8s.io 查询确认值与 Worker 日志一致。
2. HPA 使用 Pods 类型指标 mock_worker_active_requests，AverageValue 为 3，最少 1、最多 4。指标来自被扩容的 Worker。Gateway 队列深度仅作对照。缩容稳定窗口设为 120 秒。
3. Gateway 以只读、命名空间级 EndpointSlice list/watch 发现目标 Service 的就绪地址，按 Pod UID 区分实例，使用 client-go 的 EndpointSlice SharedInformer，启动等待缓存同步，断线后由客户端库恢复监听和必要的重新列举。回调只入队，后台按缓存全量聚合目标 Service 的切片并幂等更新实例，处理增删改与重复事件。禁止手写原始 Watch 循环或在回调中阻塞拨号。每个新增就绪副本增加 4 个可派发名额。终止中或未就绪节点立即停发，旧请求保留计数直到完成。先从可选集合移除，再等待在途归零后关闭连接。Worker 的 preStop 触发排空，readiness 失败并拒绝新 RPC，SIGTERM 进入限时 GracefulStop，超时调用 Stop。
4. 以固定间隔约 14 RPS、Mock 每次处理 1 秒持续施压 240 秒，对比固定单副本和 HPA。采集副本数、每 Pod 指标及完成量、排队 P95、拒绝率、成功吞吐。扩容目标 1→4，观察新增 Pod 真实接流。停止施压后等待缩回 1，检查在途任务的终态。记录实际时间线，未达到目标按失败排查。
5. 按实际就绪与接流时间分段。1→2→3→4 为参考轨迹，记录实际变化，不要求固定轮数。扩容过渡期单列 429、504，不能从总失败率剔除。四副本均接流且前期积压消退后统计稳态，窗口不足则延长施压并记录原因。与同等时长单副本窗口比较成功吞吐及排队 P95，报告样本量。确定性流量下稳态拒绝率目标为零，非零时排查抖动、排队和容量，不把理论容量当作保证。停压后另计缩容时间，确认两端在途、队列与预留均归零。
6. 提交可重建集群的脚本、固定版本清单、受限 RBAC、资源 requests/limits、探针、压测与清理命令。结论限定为模拟 Worker 水平扩缩，不外推到物理 GPU。

### 为什么扩 Worker

一个 Gateway 的本地限制无法协调多个 Gateway 的总派发量。若两个副本分别认为自己有 4 个名额，但共用同一台只支持 4 个并发的模型服务，最多会尝试派发 8 个请求。v1 以单 Gateway 管理调度，扩容对象必须具备独立处理能力。每个 Mock Pod 新增 4 个执行位置，复用同一张物理显卡的多个进程没有同等保证。

```mermaid
flowchart TD
  W[Worker Pod 的活跃请求数] --> P[ServiceMonitor 与 Prometheus]
  P --> A[Adapter 与 Custom Metrics API]
  A --> H[HPA 调整 Worker 副本]
  H --> D[新增或终止 Pod]
  D --> E[EndpointSlice 更新]
  E --> G[Gateway 更新连接池]
  G --> W
```

逐层核实 Pod 的指标归属、HPA 期望副本、实际就绪副本、连接池可派发实例和每 Pod 成功量。只有新增实例实际完成请求，才能证明扩容链路有效。固定单副本与动态扩容都保留冷启动和稳定阶段结果。

## 09 · 实验与交付证据

| 实验 | 对照与主要问题 | 关键证据 |
|---|---|---|
| 背压 | 直接并发、仅限等待、完整背压。积压是否从队列转移到了协程？ | 两进程峰值、各层拒绝原因、恢复曲线 |
| 调度 | A、B、C 使用同一条长短请求到达轨迹。短请求收益是否牺牲长请求？ | 分组 P95、最大等待、完成率与超时 |
| 故障 | 可控延迟、取消、断流、进程退出。两端能否清理？ | 终态计数、执行器停止事件和最终占用 |
| HPA | 固定 1 Pod 与 1–4 Pod。新增容量能否实际利用？ | 扩缩时间线、每 Pod 完成量、队列与拒绝率 |
| OpsDesk 联调 | 15 例真实远程模型调用，工具观测为合成场景 | 请求兼容性、工具关联、诊断质量分别汇总 |

每次运行建议保存提交号、硬件与软件版本、配置副本、输入种子、开始与结束时间、状态分类、原始样本、执行命令和结论。报告每秒成功完成量时使用相同观测窗口，并写清预热、排空及失败样本处理方式。不能只看成功请求的 P95，快速拒绝更多请求也可能使该数字下降。

发布前核对每项结论的证据。不得将配置并发数当作实测吞吐，将代理层请求减少当作模型加速，或将旧仓库成果写成此次重构的实测结果。

## 10 · 20 天实施与发布清单

以下编号与 ROADMAP.md 对齐。保留现有仓库时以实际任务勾选和验收记录判断进度。本节呈现设计冻结时的完整计划。

20 个有效开发日为估算。以下均为待实施任务。按编号推进，每项以可重复测试或实测记录验收。范围见 SPEC.md，协作约定见 [AGENTS.md](../AGENTS.md)。

### Phase 1 · Day 1–4 · 双进程与 Unary RPC

- [ ] A1 建立单 Go Module、cmd/gateway 和 cmd/worker。分别读取配置，验证地址和容量，提供进程健康检查。两个二进制可单独启动和响应 SIGTERM。
- [ ] A2 使用 proto3 optional 保留 content 与 usage 计数存在性。编写 inference.v1 契约、Buf 配置和可重复生成命令。验证中文、换行、空内容、函数参数 JSON 的 Protobuf 往返。
- [ ] A3 Worker 注册 Generate、GetStatus 和标准 Health，提供可控时延的 Mock 执行器与本地硬并发限制。饱和时立即返回带原因的 ResourceExhausted。
- [ ] A4 Gateway 接入 Gin、静态鉴权和模型映射。真实 TCP 跑通 HTTP → gRPC → Mock，核对文本原文和 400、404、429、503、504 映射。

### Phase 2 · Day 5–7 · 流式与应用联调

- [ ] B1 GenerateStream 转 SSE。覆盖切分工具参数、缺失 usage、终帧后错误、首帧前失败、中途断流、慢读及正常 [DONE]。
- [ ] B2 Worker 对接 Ollama，Gateway 直连远程兼容 API。验证 Worker 离线时远程池仍可用。分别保留本地文本流及 OpsDesk 工具调用、工具回填和最终回复记录。
- [ ] B3 测试客户端断开与截止时间传播。观察 Gateway RPC 结束、Worker 执行退出、上游 HTTP 关闭，分别核对两端占用归零。

### Phase 3 · Day 8–11 · 调度与回收

- [ ] C1 Gateway 单层有界队列、入口限制、池与实例容量预留。阻塞 Worker，填满队列，下一请求快速拒绝。
- [ ] C2 覆盖排队超时、取消与派发竞争、在途任务排空、超时强停。核对终态唯一和两端各自只释放一次。
- [ ] C3 验证 max_tokens 按池默认值、显式覆盖、超限拒绝及预留与执行值一致。实现 FIFO、FIFO 加预算、优先级老化加预算三套配置。可控时钟验证超额拒绝、严格队首等待和老化任务获得下一次足够容量。
- [ ] C4 重复并发测试并运行 go test -race ./...。验证队列、在途、预留量归零，记录资源峰值与失败种子。

### Phase 4 · Day 12–14 · 资源、路由与观测

- [ ] D1 Worker 假 Reader 回放 84%、91%、88%、85%、采样过期、恢复。另行验证真实 NVML 采样，无需制造 OOM。
- [ ] D2 按 local_reserved 唯一计量调度占用，验证旧满载快照不阻塞派发、满载仍允许接流。维护每实例 ClientConn、Health、GetStatus 和最少在途路由。两个静态 Worker 验证状态过期、过载、故障隔离与恢复，确认无重复执行。
- [ ] D3 Compose 集成 Prometheus、Grafana、OTel、Jaeger。保存一条可区分排队、RPC、首内容和生成的跨进程 Trace，核对流中途失败计数。

### Phase 5 · Day 15–17 · 实验与联调

固定提交、硬件、模型、输入轨迹、随机种子、到达速率和超时。每组至少三次，分列成功、拒绝、失败、超时、取消。保留原始数据、复现命令与退化样本。

- [ ] E1 背压实验。隔离 Mock 环境中比较直接并发、仅限队列、完整背压。保持 Worker 容量一致，记录两端在途峰值、goroutine、堆内存、成功吞吐和恢复时间。压测端设硬上限。
- [ ] E2 混合长短负载对比三种调度配置。两类请求各报 P95、最大等待、成功吞吐及超时率。单独分析预算影响与优先级老化的合并影响。
- [ ] E3 注入超时、503、Worker 退出、流中断及批量取消。核实 Mock 实际停止、容量归还与故障恢复。
- [ ] E4 OpsDesk 经远程池执行 15 例，区分协议成功与诊断质量，注明真实模型和合成工具观测。引用旧压测写放弃代理微批的决策记录。

### Phase 6 · Day 18–20 · Kubernetes 必验收

- [ ] F1 kind 部署单 Gateway 和 Worker Deployment。配置命名空间级只读 RBAC、资源限制、探针和排空。手动扩缩，验证 client-go EndpointSlice SharedInformer 缓存同步、重连和幂等更新、连接池更新及终止 Pod 停派。
- [ ] F2 使用 5 秒抓取和按 Pod 即时 Gauge。安装 kube-prometheus-stack、ServiceMonitor 和 prometheus-adapter。逐层核对 mock_worker_active_requests、Pod 标签、Custom Metrics API 与 HPA 当前值。空闲应返回零。
- [ ] F3 以 14 RPS 施压 240 秒，分列过渡期 429/504 与四副本稳态拒绝率，目标为零，必要时延长稳态观测。按本文第 08 节执行固定单副本与 HPA 对照。记录 1→4→1 目标与实际时间线、各 Pod 完成量、排队 P95、成功吞吐、拒绝率和缩容中断情况。提交一键部署、复现、清理命令及 README。

### v1.0.1 回归测试索引

| 任务 | 建议测试名 | 关键断言 |
|---|---|---|
| A2 | TestMissingUsagePreservesPresence | 未提供与显式零值往返可区分 |
| A2/B1 | TestToolCallNullContentRoundTrip | 无文本工具调用恢复 null，显式空串保留 |
| A3 | TestSaturatedWorkerRemainsAccepting | 满载仍报告可接流，实际超额调用被拒绝 |
| C1 | TestLocalReservationNeverExceedsCapacity | 并发派发不超实例硬上限 |
| C3 | TestPoolDefaultMaxTokens | 省略参数时不同池采用各自默认值 |
| C3 | TestExplicitMaxTokensOverridesDefault | 合规显式值优先，越界返回 400 |
| D2 | TestStaleRemoteActiveDoesNotBlockDispatch | 冻结满载快照，释放本地名额后在下次轮询前派发 |
| F1 | TestEndpointSliceReconcileIdempotent | 重复事件不重复拨号，旧 UID 删除不影响新实例 |

**发布条件**：所有任务有可核验记录。缺模型凭据、真实 GPU 或集群时标记未验证，先做独立任务。不得以 Mock 结果替代真实模型验证，也不得将模拟 Worker 扩容写成物理 GPU 扩容。

## 11 · AI 辅助开发约定

以下规则与 AGENTS.md 对齐。单独使用本手册时，以第 04–08 节作为技术规格、第 10 节作为任务清单。

### 每次任务

1. 阅读同目录的 SPEC.md 与 ROADMAP.md。默认从第一个依赖满足的未完成任务开始，首次为 A1。一次只推进当前编号，用户明确指定范围时按其要求执行。
2. 明确可观察行为、失败场景与验收命令。先写最小失败测试，再实现。按需建立目录，不生成未来阶段的空框架。
3. 结束时列出变更、设计取舍、实际运行的命令、结果和未验证项。有验收证据再勾选任务。发现文档冲突时指出具体影响，产品行为以 SPEC.md 为准。

### Git 与三方协作

Go 中文注释规范、Git 操作和审查流程以根目录 [AGENTS.md](../AGENTS.md) 为准。用户负责验收与合并，Gemini 主开发，GPT 默认只读审查。写入方按独立功能验证并自动完成本地提交；默认经审查与用户授权后本地 `--no-ff` 合并 main 并按授权推送核对 CI（用户需要时仍可走 PR），合并、推送、创建 PR 和删分支另需授权。交接时注明基线与待审版本，并单列未提交和未跟踪文件。

### 不可破坏的边界

- 单仓、单 Go Module。cmd/gateway 装配 Gin、调度、路由、远程 HTTP 与 gRPC 客户端。cmd/worker 装配 gRPC 服务、本地并发限制、显存保护和 Mock 或 Ollama 执行器。基准工具不作为常驻服务。
- 仅 Gateway 排队。Worker 立即准入或拒绝。远程池直连 HTTP，本地和模拟池均走 gRPC。集成验收使用两个实际进程和 TCP，禁止靠进程内调用绕过 RPC。
- api/proto/inference/v1 是契约来源，Buf 生成 gen/inference/v1。禁止手改生成物、复用已删除字段号或用错误字符串判断状态。修改协议同步更新两端与往返测试。
- 只用 local_reserved 调度，检查与预留不可分割。远端活动数仅对账，瞬时满载不改变 accepting_requests。使用可控时钟验证旧快照不会挡住新任务。
- content 与 usage 标量用 proto3 optional。按池解析 max_tokens，合法显式参数优先，预留和实际执行共用同一值。
- K8s 发现使用 client-go EndpointSlice SharedInformer，等待缓存同步，回调不拨号，后台幂等协调。禁止手写原始 Watch 循环。HPA 使用每 Pod 即时 Gauge，分开记录扩容过渡和稳态。
- 每实例复用 ClientConn。先停派再排空，再关闭连接。禁止每请求拨号。容量报告仅辅助选择，Worker 独立执行硬上限。EndpointSlice 监听必须可取消、可恢复。
- 请求上下文贯穿 HTTP、gRPC 和执行器。不得用 Background 切断请求取消。每个 goroutine 说明退出条件，锁内不做网络 I/O。Gateway 和 Worker 各有唯一的本地容量释放路径。建流成功不能计作生成成功。
- 测试默认离线，使用可控时钟和同步信号验证竞态。真实远程调用显式启用。禁止提交凭据、工单原文、完整提示或工具结果。独立保管上游 Key，不透传调用方密钥。
- 仅清理本项目创建的测试资源。保留原始实验数据和失败样本，明确真实硬件、远程 API 和模拟负载的区别。

### 验收命令

Go 模块建立后格式化修改过的 Go 源码，执行以下检查。

    go vet ./...
    go test ./...
    go test -race ./...

从 A2 起，协议变更执行 buf lint、buf generate，核对生成差异。有可比较的基线时执行 buf breaking --against 指定基线并记录引用。并发修改增加重复测试。流式修改覆盖首帧前后失败与取消回收。部署修改核验 Pod 就绪、指标归属、新副本接流、缩容排空及连接释放。缺少运行条件时明确记录，禁止声明通过。

## 12 · 如何在以后继续使用

**长期维护规则**：本文记录设计意图、项目全貌和冻结基线。原有 SPEC.md 维护细化协议，ROADMAP.md 维护实时进度，AGENTS.md 维护协作方式。行为有变更时，在同一提交中同步本文与对应文件，写明原因、影响和验证依据。任何冲突先核对用户确认的决策及当前代码与测试，明确差异，不把计划自动当成已经交付的功能。

### 新会话可以直接使用的开工说明

> 先读 InferGate 项目手册，核对仓库中已有的规格、任务记录和协作约定。以实际提交、测试及验收记录判断当前进度。空仓库从 A1 开始，已有实现只推进下一项依赖满足的任务。先说明对外行为、失败路径与验收方法，再写测试和实现。完成后报告代码变化、运行过的命令、未验证项和下一任务编号。保持单仓双进程、远程 HTTP 直连、本地 gRPC、单层排队及 Worker HPA 的边界。

### 交接记录模板

| 字段 | 每次结束填写 |
|---|---|
| 当前提交与任务编号 | 分支、提交号、任务状态 |
| 变更与决策 | 改了什么，为什么，哪些接口受影响 |
| 验收证据 | 命令、运行环境、结果与报告位置 |
| 遗留事项 | 未验证行为、真实环境依赖及风险 |
| 下次入口 | 下一编号、依赖和优先检查的文件 |

**v1.0.1 修订**：修复过期满载快照参与调度的问题，明确字段存在性、分池输出预算、Informer 与扩缩容验收。第 10 节列出八项新增回归要求。

**首版记录**：2026-12-27，整合双进程规格、六阶段路线与协作约定。本文未执行模型调用、GPU 压测或 Kubernetes 部署。
