# InferGate v1.0.1｜技术规格 · Gateway + gRPC Worker

**范围：独立推理网关与 Worker，进度见 [ROADMAP.md](ROADMAP.md)。** 外部业务项目接入留待项目完成后另行评估。目标是让不同长度和时延要求的请求共享有限推理容量，同时让排队、拒绝、取消和扩缩容行为可测。以下数字为实验初值与验收条件，均非压测结果。

## 1. 部署边界

单仓、单 Go Module、两个独立进程。按模型别名静态选池，每池只有一个 Gateway 等待队列。Gateway 负责调度，Worker 只做即时准入与执行，不设第二层等待队列。

```mermaid
flowchart TD
  C[HTTP Client / Bench] -->|HTTP + SSE| G[cmd/gateway · Gin]
  G --> Q[按池排队与预留容量]
  Q -->|远程池 HTTP| R[OpenAI 兼容提供方]
  Q -->|本地池 gRPC| W[cmd/worker · 并发与显存检查]
  W --> O[Ollama]
  W --> M[Mock 执行器]
```

Gateway 监听 HTTP :8080。Worker 监听内部 gRPC :50051 和管理 HTTP :9091。Mock 与 Ollama 是同一 Worker 二进制的两种启动模式，每个实例只启用一种。Compose 用静态地址，kind 用 EndpointSlice。远程池使用独立 HTTP 并发配置，不依赖 Worker 健康。

| 运行环境 | 后端 | 负责验证 |
|---|---|---|
| 本地 Compose | Mock，可选连接宿主机 Ollama | 并发、流式、真实 GPU 资源保护 |
| 远程推理 | OpenAI 兼容端点 | 验证普通响应、流式响应和协议兼容性 |
| kind 集群 | 单 Gateway，1 至 4 个 Mock 模式 gRPC Worker | Pod 发现、容量变化、HPA 和缩容排空 |

单网关是 v1 的容量边界。kind 采用 Recreate 更新网关，允许升级期间短暂不可用。Worker 自身也硬限制并发。远程和本地模型各自独立配置，禁止请求在不同提供方之间自动切换。没有多网关全局配额、高可用或真实 GPU 自动扩容承诺。

### A1 启动与配置契约

单 Module 为 `github.com/Li-PengSheng/InferGate`。A1 只读取本进程的环境变量，未设置时使用下表默认值。显式空值报错，不加载 .env、YAML 或热更新。容量是启动配置，后续任务接入实际限流。

| 进程 | 环境变量 | 默认值 | 用途 |
|---|---|---|---|
| Gateway | INFERGATE_GATEWAY_HTTP_ADDR | :8080 | HTTP 监听 |
| Gateway | INFERGATE_GATEWAY_MAX_HANDLERS | 64 | 入口活跃 Handler 上限 |
| Worker | INFERGATE_WORKER_ADMIN_ADDR | :9091 | 管理 HTTP 监听 |
| Worker | INFERGATE_WORKER_GRPC_ADDR | :50051 | A1 校验格式，A3 启动 gRPC |
| Worker | INFERGATE_WORKER_MAX_CONCURRENCY | 4 | 单实例执行上限 |

- 地址采用 host:port，允许空主机和带方括号的 IPv6。端口须为十进制 1–65535，容量须为十进制正整数且不溢出 int。Worker 两个监听地址完全相同时拒绝启动。配置无效或实际监听失败时进程非零退出，指出字段或失败阶段，不打印完整配置。
- 两个二进制可独立启动，无需对端或模型。各自在 HTTP 监听端口提供 GET /healthz，存活时返回 200。A1 不承诺调度就绪，不用固定成功响应代替 /readyz。收到 SIGTERM 后停止监听，正常关闭时退出码为 0。
- 验收覆盖默认值、显式覆盖、进程配置隔离、空值、非法端口、容量为零或负数及溢出。用两个真实二进制和 TCP 验证健康检查、HTTP 端口占用失败、独立停机与端口释放。gRPC 业务联调留到 A4。

### A3 Worker gRPC 与 Mock 执行器约定

在保持 A1 环境变量与 A2 Protobuf 契约不变的基础上，A3 冻结以下 Worker 工程配置与确定性 Mock 行为：

| 环境变量 | 默认值 | 校验与用途 |
|---|---|---|
| INFERGATE_WORKER_MAX_CONCURRENCY | 4 | 范围收紧为 `[1, math.MaxInt32]`，与 `StatusResponse.max_concurrency` (`int32`) 对齐 |
| INFERGATE_WORKER_MOCK_DELAY | 1s | Go duration 格式且须 `>= 0`（支持 `0s`/`10ms`/`100ms`/`1s`）；显式空值、负数或非法格式拒绝启动 |
| INFERGATE_WORKER_ID | 启动期自动生成 | 可选显式覆盖；未设置时在启动期生成一次稳定本地标识，生命周期内不变；显式空值或含首尾空白报错 |
| INFERGATE_WORKER_SHUTDOWN_TIMEOUT | 5s | 正数 Go duration；`SIGINT`/`SIGTERM` 后管理 HTTP 与 gRPC 共享的排空停机预算，超时强制终止 |

- **Mock 执行器行为**：A3 Mock 为确定性回显执行器（不模拟真实 Token 截断、工具执行或 GPU 推理）。使用可取消 `time.Timer` + `select` 模拟 `MockDelay` 并响应 RPC `context` 取消与 deadline；原样返回请求中最后一条 `user` 消息的 UTF-8 内容作为 `assistant` 回复，`finish_reason` 为 `"stop"`，`model` 保持请求值，`usage` 保持缺失（不伪造统计），不向日志输出提示词或生成文本。
- **Worker 非阻塞准入与 Health**：Worker 仅做即时准入或拒绝，不设内部等待队列。瞬时满载时 `GetStatus` 仍报告 `accepting_requests = true`，标准 gRPC Health 保持 `SERVING`；超额 `Generate` 立即返回 `ResourceExhausted` 并附带 `google.rpc.ErrorInfo{reason: "CAPACITY_FULL"}`，且不进入执行器。`GenerateStream` 在 A3 保持标准 `Unimplemented`。

### A4 Gateway 配置与非流式 Unary 契约

在保持 A1/A2/A3 契约不变的基础上，A4 冻结 Gateway 非流式接入层（Gin + 单个静态 Mock 模型池 + 复用 gRPC ClientConn）的环境变量与工程默认值（下列数值均为 A4 工程初值，不作为压测结论或模型容量承诺）：

| 环境变量 | 默认值 | 校验与用途 |
|---|---|---|
| INFERGATE_GATEWAY_API_KEY | 必填（无默认值） | 静态 Bearer 鉴权密钥；拒绝缺失、空值、空白、逗号及 CR/LF 等非可见 ASCII 字符；请求仅允许恰好一个 `Authorization` Header；绝不打印日志或透传至 Worker |
| INFERGATE_GATEWAY_WORKER_ADDR | `127.0.0.1:50051` | 单个静态 Worker gRPC 拨号地址；须为明确 `host:port`，拒绝空主机、通配 IP（`0.0.0.0`/`[::]`）及协议前缀 |
| INFERGATE_GATEWAY_MODEL_ALIAS | `mock-chat` | 对外暴露的模型别名；客户端只能提交已配置别名，未知别名或直接提交上游模型名均返回 404 |
| INFERGATE_GATEWAY_UPSTREAM_MODEL | `mock` | 写入 `GenerateRequest.model` 下发给 Worker 的实际模型名；HTTP 响应始终恢复对外别名 |
| INFERGATE_GATEWAY_DEFAULT_MAX_TOKENS | `512` | 请求省略 `max_tokens` 时采用的池默认输出上限；须满足 `0 < default <= max_output <= math.MaxInt32` |
| INFERGATE_GATEWAY_MAX_OUTPUT_TOKENS | `4096` | 显式 `max_tokens` 允许上限；须为不超过 `math.MaxInt32` 的正整数 |
| INFERGATE_GATEWAY_REQUEST_TIMEOUT | `10s` | 正数 Go duration；从 HTTP 请求入口开始计算的端到端超时预算（同时约束请求体读取阶段与 Worker RPC 阶段），并遵守调用方上下文中更早的 deadline |

- **接入边界**：Gateway 不依赖 Worker 先行在线即可启动；整个进程生命周期复用单个 `grpc.ClientConn`（当前本地开发采用明文 gRPC，关闭 `WaitForReady`、不做每请求拨号或自动重试）。Gin 关闭尾斜杠/路径自动重定向并启用 `HandleMethodNotAllowed`，使未知路径（404）与错误方法（405）均携带 `X-Request-ID` 与统一 JSON 错误信封。
- **请求处理顺序**：入口生成独立 `X-Request-ID` 并锚定超时截止时间 → 安全异常恢复 → `/healthz`（免鉴权、免入口限流）或业务链（唯一静态 Bearer 鉴权 401 → 非阻塞入口 Handler 限流 429 → `1 MiB` 请求体与 `ResponseController.SetReadDeadline` 读超时约束 413/504 → 原始 UTF-8 与孤立 JSON 代理项校验 400 → 严格单 JSON 解析与模型映射 400/404 → 一次性 `max_tokens` 解析 → Worker `Generate` RPC → HTTP JSON 响应）。`stream=true` 在 A4 阶段明确返回 400（B1 起按下方流式契约支持），A4 阶段暂不伪造 `/readyz`。
- **停机顺序**：收到 `SIGINT`/`SIGTERM` 后，先停止接收新 HTTP 连接并在停机预算内排空在途请求（超时取消请求上下文并强制关闭），待 HTTP 服务退出后再关闭共享 `ClientConn`。

### B1 流式推理与 SSE 安全上限约定

在保持 A1–A4 契约与 `api/proto/inference/v1/inference.proto` 冻结不变的基础上，B1 正式启用 `POST /v1/chat/completions` 的 `stream=true`（及 `stream_options.include_usage`）与 Worker `GenerateStream` RPC，并冻结以下工程初值（均非压测结论）：

| 环境变量 | 默认值 | 校验与用途 |
|---|---|---|
| INFERGATE_GATEWAY_STREAM_WRITE_TIMEOUT | `5s` | 正数 Go duration；SSE 单次下游 `Write + Flush` 等待上限，实际写截止时间取 `min(now + StreamWriteTimeout, effectiveDeadline)` |
| INFERGATE_GATEWAY_MAX_SSE_EVENT_BYTES | `65536` | 正整数（`<= math.MaxInt32`，默认 `64 KiB`）；单个 SSE 事件（含 `data: ` 与 `\n\n`）最大字节上限，超限中止流 |

- **共享准入与串行推送**：Worker 侧 `GenerateStream` 与 `Generate` 共享同一个本地 `*worker.Admission` 硬上限，校验先于准入，执行器分片生成与 `stream.Send` 严格串行；Mock 流式执行器按 Unicode 码点（rune）切分文本以保护 UTF-8 多字节字符，不伪造 `usage`，并在取消或 `Send` 失败时立即退出归还名额。
- **SSE 状态机与首帧前后边界**：Gateway 串行执行 `Recv → SSE Write → Flush`，绝不因 `GenerateStream` 建流成功就提前提交 `HTTP 200`；首帧前错误映射为统一非流式 JSON 错误；收到唯一合法 `FinalChunk` 后暂存，直到下一次 `Recv()` 确认正常 `io.EOF` 才依次输出 `finish_reason`、按需 `usage` 尾帧及唯一 `data: [DONE]`；已提交后出错若下游可写则以有界短宽限（`min(StreamWriteTimeout, 500ms)`）写出一条 `data: {"error":...}` 后立即终止，严禁补发 `[DONE]` 或自动重试。
- **SSE 写保护与错误传播边界**：每帧写出前强制经 `http.ResponseController.SetWriteDeadline` 施加写截止时间，底层 `ResponseWriter` 必须支持 `SetWriteDeadline`（如标准 `net/http.Server` 经 Gin `Unwrap()` 暴露），不支持或设置失败按 fail-closed 立即拒绝或中止流，严禁静默降级为无界写入；Flush 阶段须沿 `Unwrap()` 链优先调用底层 `FlushError() error` 以可靠感知刷出错误；写入前请求总预算耗尽与真实套接字写失败分开处理（首帧前返回 `504` JSON，已提交后在下游可写时以有界短宽限写出 SSE `request_timeout` 错误且不补发 `[DONE]`）。

### B2 模型后端接入配置与边界约定

在保持 A1–B1 契约与 `api/proto/inference/v1/inference.proto` 冻结不变的基础上，B2 引入 Worker 本地 Ollama 执行器与 Gateway 可选远程 OpenAI 兼容 HTTP 模型池（所有默认数值均为工程初值，非压测结论）：

| 进程 | 环境变量 | 默认值 | 校验与用途 |
|---|---|---|---|
| Worker | INFERGATE_WORKER_BACKEND | `mock` | 单进程唯一执行器类型，仅允许 `mock` 或 `ollama` |
| Worker | INFERGATE_WORKER_OLLAMA_BASE_URL | `http://127.0.0.1:11434` | Ollama HTTP 基础地址（仅允许 `http`/`https`，禁止内嵌凭据、查询串、片段与通配 IP） |
| Worker | INFERGATE_WORKER_OLLAMA_NUM_THREAD | 未设置（省略） | 可选 Ollama CPU 推理线程数（单位：线程数，范围 `[1, math.MaxInt32]`）；未设置时不向 Ollama `options` 写入 `num_thread`；仅作用于 `ollama` 后端，禁止由外部请求覆盖 |
| Gateway | INFERGATE_GATEWAY_REMOTE_BASE_URL | 未启用 | 远程 OpenAI 兼容 API 基础地址（拼接 `/chat/completions`）；任一 `INFERGATE_GATEWAY_REMOTE_*` 出现即启用远程池并强制校验必填项 |
| Gateway | INFERGATE_GATEWAY_REMOTE_API_KEY | 启用时必填 | 远程上游独立 Bearer 密钥；严禁复用或透传 Gateway 对外 `API_KEY` |
| Gateway | INFERGATE_GATEWAY_REMOTE_MODEL_ALIAS | `remote-chat` | 远程池对外模型别名，严禁与本地池 `INFERGATE_GATEWAY_MODEL_ALIAS` 重复 |
| Gateway | INFERGATE_GATEWAY_REMOTE_UPSTREAM_MODEL | 启用时必填 | 下发给远程 API 的实际模型名称（对外响应仍恢复配置别名） |
| Gateway | INFERGATE_GATEWAY_REMOTE_MAX_CONCURRENCY | `8` | 远程池独立非阻塞有界并发上限（范围 `[1, math.MaxInt32]`，满载返回 `429 remote_capacity_full`） |
| Gateway | INFERGATE_GATEWAY_REMOTE_DEFAULT_MAX_TOKENS | `2048` | 远程池省略 `max_tokens` 时的默认输出上限（须 `<= max_output`） |
| Gateway | INFERGATE_GATEWAY_REMOTE_MAX_OUTPUT_TOKENS | `4096` | 远程池显式 `max_tokens` 允许上限 |
| Gateway | INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT | `14s` | 远程池端到端总超时预算（须 `> 0`） |

- **后端安全与边界**：Ollama 与远程兼容客户端均复用共享 `http.Client`/`Transport`、禁用 HTTP 自动重定向（防止 3xx 跳转泄露上游凭据）、不做业务自动重试，并施加非流式响应体上限（`4 MiB`）与流式单事件上限（`256 KiB`）及 UTF-8/孤立代理项校验；Ollama 执行器在准入前明确拒绝不支持的 `tools`/`tool_calls`/`tool` 消息（返回 `400`），不静默丢弃字段；远程池完全独立于 Worker 健康与 Worker Admission，并直接复用 B1 唯一串行 SSE 状态机。
- **CPU 线程数与 Worker 并发上限的区别**：`INFERGATE_WORKER_OLLAMA_NUM_THREAD` 控制 Ollama 处理单次 CPU 推理请求时的内部计算线程数（不硬编码默认线程数，也不按宿主 CPU 核数自动猜测），仅在 Worker 启动时显式设置；`INFERGATE_WORKER_MAX_CONCURRENCY` 控制单个 Worker 实例同时准入的并发请求数。真实 CPU 推理或远程长回复场景下，本地默认 `10s` 与远程默认 `14s` 超时初值可能不足，需按具体模型与硬件显式覆盖 `INFERGATE_GATEWAY_REQUEST_TIMEOUT` 与 `INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT`。

### C1 调度、单层有界 FIFO 队列与容量预留契约

在保持 A1–B3 契约与 `api/proto/inference/v1/inference.proto` 冻结不变的基础上，C1 在 Gateway 引入每模型池单层有界 FIFO 等待队列与推理实例 `local_reserved` 原子容量预留（以下默认数值均为工程初值，非压测结论）：

| 环境变量 | 默认值 | 单位与合法范围 | 用途与零值语义 |
|---|---|---|---|
| `INFERGATE_GATEWAY_LOCAL_MAX_CONCURRENCY` | `4` | 请求数，`[1, math.MaxInt32]` | 本地模型池运行并发上限（同时运行的最大请求数） |
| `INFERGATE_GATEWAY_WORKER_CAPACITY` | `4` | 请求数，`[1, math.MaxInt32]` | Gateway 侧登记的静态本地 Worker 实例容量上限（仅在 Gateway 侧独立维护 `local_reserved`，不读取 Worker 环境变量，亦不替代 Worker 本地硬并发上限） |
| `INFERGATE_GATEWAY_LOCAL_QUEUE_CAPACITY` | `16` | 请求数，`[0, 65536]` | 本地模型池单层 FIFO 等待队列上限；`0` 表示显式禁用排队（满载立即拒绝 `429 capacity_full`） |
| `INFERGATE_GATEWAY_LOCAL_MAX_QUEUE_WAIT` | `2s` | Go duration，`> 0` | 本地模型池单次请求最长排队时间（与端到端 `INFERGATE_GATEWAY_REQUEST_TIMEOUT` 取较早者，绝不延长总超时） |
| `INFERGATE_GATEWAY_REMOTE_QUEUE_CAPACITY` | `16` | 请求数，`[0, 65536]` | 远程模型池单层 FIFO 等待队列上限；`0` 表示显式禁用排队（满载立即拒绝 `429 remote_capacity_full`） |
| `INFERGATE_GATEWAY_REMOTE_MAX_QUEUE_WAIT` | `2s` | Go duration，`> 0` | 远程模型池单次请求最长排队时间（SPEC 初值 `2s`；与 `INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT` 取较早者） |

- **请求生命周期与统一准入**：入口 `HandlerLimiter` 继续在读取请求体之前执行非阻塞准入（满载立即返回 `429 max_handlers_reached`，不进入等待队列）。请求通过鉴权、读体、校验与模型池路由后，统一提交至 `internal/scheduler`（替代此前远程池单独的 `RemoteLimiter`，避免双层并发限制），仅在取得原子容量 `Lease` 后才开始执行本地 gRPC 或远程 HTTP 调用；`Lease` 覆盖完整 Unary 或 SSE 生命周期，绝不在建流成功或输出首帧时提前归还，并在执行结束后通过唯一 `defer lease.Release()` 幂等释放并立即唤醒等待队首。
- **单层队列与原子不变量**：每模型池仅由一个串行调度循环维护 FIFO 等待队列，使用无缓冲提交通道（绝不通过多层 buffered channel 隐式扩大等待容量），且不在队列等待期间额外派生执行协程。所有池运行数（`0 <= pool_running <= pool_capacity`）、实例预留（`0 <= local_reserved[i] <= instance_capacity[i]`）、可用后端判定以及紧邻容量递增前的最新时间/取消复核都在同一把短内存锁的不可分割临界区内完成（锁内严禁网络 I/O、阻塞 channel 操作或可重入回调），只依据 `local_reserved` 判定余量；多池共享同一物理实例时共享唯一实例账目，释放后立即向关联等待池发送非阻塞唤醒（轮转起点避免固定偏向，不宣称严格跨池公平）。调度循环与 `Submit` 等待路径均不执行同步入队日志回调，也不在 Gateway 额外启动后台日志消费协程，避免外部日志 I/O 阻塞容量释放、取消回收或停机退出。
- **错误与停机边界**：
  - `429 max_handlers_reached`：Gateway 入口 Handler 满载，未进入调度队列；
  - `429 queue_full`：目标模型池等待队列已满，未触碰后端；
  - `429 capacity_full` / `429 remote_capacity_full`：目标池显式设置 `QueueCapacity=0` 且运行满载，或 Worker 独立硬上限返回 `CAPACITY_FULL`；
  - `504 queue_timeout`：请求超过 `MaxQueueWait` 仍在队列中等待；`504 request_timeout`：端到端总预算先于（或等于）`MaxQueueWait` 到期或执行阶段超时；若两预算均已到期，按先到期的预算一致归类，而客户端主动断开始终维持 `cancelled` 优先；排队中的流式请求超时/拒绝绝不提前提交 `HTTP 200`；
  - `503 worker_unavailable`：池绑定实例全部已知不可派发时快速失败，不进入等待队列；
  - `503 service_shutting_down`：Gateway 收到 `SIGINT`/`SIGTERM` 时立即关闭调度器新准入并唤醒队列中未派发任务，已派发在途请求继续持有 `Lease` 并在 `httpserver.Serve` 排空窗口内完成退出。

### D1 Worker GPU 显存保护配置与边界约定

在保持 A1–C1 契约与 `api/proto/inference/v1/inference.proto` 冻结不变的基础上，D1 为 `ollama` 后端 Worker 提供可选本地 GPU 显存准入保护（默认关闭，Mock 与 CPU Ollama 无需 GPU）：

| 环境变量 | 默认值 | 校验与用途 |
|---|---|---|
| `INFERGATE_WORKER_GPU_GUARD_ENABLED` | `false` | 仅允许 `"true"` 或 `"false"`；禁止与 `INFERGATE_WORKER_BACKEND=mock` 组合 |
| `INFERGATE_WORKER_GPU_UUID` | 未设置 | 启用保护时必填，显式绑定单一 NVIDIA GPU UUID（禁止含空白或回退至 GPU 0） |
| `INFERGATE_WORKER_GPU_READER` | `auto` | 采样后端：`auto`（NVML 优先，初始化或采样失败自动回退同 UUID `nvidia-smi`）、`nvml` 或 `nvidia-smi` |

- **具名默认常量**：高水位暂停 `90%`（`used/total >= 90%`，128 位精确整数比较避免溢出）、低水位恢复 `85%`（`used/total <= 85%`）、采样周期 `1s`、过期阈值 `5s`（`age > 5s` 判 `STALE`）、`nvidia-smi` 单次子进程超时 `2s`（独立进程组 + `WaitDelay` 防止孙进程持住管道）。
- **迟滞与新鲜度正交**：`paused` 记忆状态与 `STALE` 过期判定严格分离——`91%（PAUSED）→ >5s（STALE）→ 88%` 仍保持 `PAUSED` 直到降至 `<= 85%`；首次有效样本直接落在 `(85%, 90%)` 区间时因尚未触及 `90%` 高水位，保持 `OK`。采样失败或非法样本（`total==0` / `used>total`）绝不刷新有效采样时间。
- **准入与 `GetStatus` 边界**：`Admission.Acquire()` 严格按 `draining`（`Unavailable`）→ `GPU_GUARD`/`GPU_STALE`（`ResourceExhausted` + `ErrorInfo` → Gateway HTTP 503）→ `CAPACITY_FULL`（`ResourceExhausted` → HTTP 429）顺序执行；`draining` 不可被后续 GPU 恢复逆转；在途请求不受保护暂停影响；`GetStatus` 仅读内存快照（不触碰 GPU、不占名额），`status_sampled_at_unix_ms` 与 `gpu_sampled_at_unix_ms` 独立，显式 `0` 字节显存保留 `optional` 存在性。

### D2 静态多 Worker 路由与健康探测约定

在保持 A1–D1 契约与 `api/proto/inference/v1/inference.proto` 冻结不变的基础上，D2 启用静态多 Worker 实例列表、每实例长期复用 `grpc.ClientConn`、独立健康探测与按预留实例路由：

| 环境变量 | 默认值 | 校验与用途 |
|---|---|---|
| `INFERGATE_GATEWAY_WORKERS` | 未设置（兼容单节点旧变量） | 静态多 Worker JSON 数组，格式 `[{"id":"worker-a","addr":"127.0.0.1:50051","capacity":2}]`；拒绝空串、`null`、空数组、未知字段、尾随数据、重复 ID、规范化后重复地址及非法容量；与显式设置的 `INFERGATE_GATEWAY_WORKER_ADDR` / `INFERGATE_GATEWAY_WORKER_CAPACITY` 互斥；`INFERGATE_GATEWAY_LOCAL_MAX_CONCURRENCY` 保持独立，不按实例容量之和自动扩大 |

- **连接与健康探测**：每个静态实例复用唯一长期 `grpc.ClientConn`（同一连接承载 `Generate`、`GenerateStream`、`Health.Check` 与 `GetStatus`，禁用 `WaitForReady` 与客户端自动重试）。所有静态实例初始不可派发，每实例运行独立可取消探测循环（`1s` 周期、`1s` 单轮超时、`5s` 状态/GPU 独立过期阈值与未来时间戳拒绝），连续 2 次完整探测成功（Health `SERVING` + 有效 `GetStatus` + `accepting_requests=true`）后开放接流；探测失败或进程重启（`GetStatus.worker_id` 变化）立即清零计数并重新确认，绝不清零在途 `local_reserved`。
- **故障隔离与预筛映射**：Gateway 严格按 `Lease.InstanceID()` 解析对应实例客户端（不静默回退默认节点），Unary 与 Stream 遇真实可用性故障（`Unavailable`、`GPU_GUARD`、`GPU_STALE`）时先于 `lease.Release()` 同步隔离并递增探测 `epoch`（丢弃在途旧探测成功结果），当前失败请求绝不重放或跨节点重试；`CAPACITY_FULL`、参数错误、客户端取消与超时绝不触发隔离。全池无可用实例时快速返回 `503`（全池同因 `GPU_GUARD`/`GPU_STALE` 保留精确错误码 `gpu_guard`/`gpu_stale`，混合故障或离线统一映射为 `worker_unavailable`），排队中全部节点下线立即唤醒并返回 `503`。

### F1 EndpointSlice 动态发现与 Worker 排空约定

在保持 D2 连接复用、探测与调度账目不变的前提下，F1 增加 Kubernetes 动态来源与 Worker 内部排空入口：

| 环境变量 | 默认值 | 校验与用途 |
|---|---|---|
| `INFERGATE_GATEWAY_DISCOVERY_MODE` | `static` | `static` 或 `kubernetes`；静态模式出现任何 `INFERGATE_GATEWAY_K8S_*` 变量即拒绝启动；`kubernetes` 模式拒绝显式 `INFERGATE_GATEWAY_WORKERS` 与 `INFERGATE_GATEWAY_WORKER_ADDR` |
| `INFERGATE_GATEWAY_K8S_NAMESPACE` | `kubernetes` 模式必填 | 监听 EndpointSlice 的 namespace（DNS-1123 label） |
| `INFERGATE_GATEWAY_K8S_SERVICE` | `kubernetes` 模式必填 | 目标 Service（DNS-1035 label）；List/Watch 都按 `kubernetes.io/service-name` 标签过滤，聚合时再次核对 namespace 与标签 |
| `INFERGATE_GATEWAY_K8S_PORT_NAME` | `grpc` | 必须存在的命名 TCP 端口（IANA 端口名），不依赖 `Ports[0]` |

- **发现生命周期**：`kubernetes` 模式使用 `InClusterConfig` 创建 typed discovery client 与专用 EndpointSlice SharedInformer；启动等待缓存同步，受调用方 Context 与 30 秒上限约束，失败返回可诊断错误并停止监听。Add/Update/Delete 回调只发送合并通知，不解析对象、不拨号、不调用 Registry。唯一后台协调循环读取缓存全量，按 Pod UID 聚合、去重、确定性排序后调用现有 `Registry.Reconcile`；失败按 `200ms → 2s` 有界退避自动重试。监听断线由 client-go 恢复；停机取消 informer 与协调循环，且停机后拒绝新的实例注册。`INFERGATE_GATEWAY_WORKER_CAPACITY` 在两种模式下都表示每个本地实例的容量（默认 4）。
- **保守端点策略**：本轮只接受 IPv4 与指定命名 TCP 端口；按 Pod UID 聚合时非可派发状态优先：同一 UID 的任意端点只要出现 terminating、未就绪（含 nil Ready，按未知/未就绪处理）、Serving 显式 false 或地址/端口异常，即阻断整个 UID，后续切片中的 ready 条目不能恢复它；同 UID 多个不同地址/端口冲突阻断，相同地址去重；两个不同可派发 UID 同时声明相同 IP:port 时全部阻断，避免按实例重复核算容量（已阻断 UID 的地址不参与该判断，保留 IP 复用恢复）；结果不依赖切片遍历顺序，冲突切片移除后可在下次快照恢复。缺少 targetRef/UID 的端点跳过，绝不用 IP 作为实例身份；其他 Service/Namespace 与 IPv6/FQDN 切片不参与目标 UID 聚合。空集合是合法状态，但缓存/API 读取失败不会被当作空集合。
- **Worker 管理端口**：在现有管理端口新增内部 `GET /readyz` 与仅接受回环 `RemoteAddr` 的幂等 `GET /drain`。`/readyz` 依据 `accepting_requests` 返回 200/503；瞬时满载仍为 200，排空或 GPU 保护不接收时为 503。`/drain` 仅接受 TCP 对端为回环地址的请求，拒绝普通非本地请求，且不信任 `X-Forwarded-For`/`X-Real-IP` 等可伪造代理头；它幂等执行 `Admission.BeginDrain` 与 gRPC Health `Shutdown` 后立即返回，不等待在途请求。Kubernetes preStop 使用同一 worker 二进制的 `worker drain` 子命令，在容器内通过回环管理端口触发该端点并立即退出（客户端请求有界超时）；随后 SIGTERM 仍进入原有共享优雅排空预算与 `GracefulStop`，超时按既有强停流程处理。管理端口不通过 Worker 公开 Service 暴露，pprof 保持默认关闭，`terminationGracePeriodSeconds` 必须大于排空与强制回收预算之和。
- F1 的固定版本部署、最小权限清单与实机验收记录见 [docs/verification/F1.md](verification/F1.md)；F2 的每 Pod 指标、ServiceMonitor、Prometheus Adapter 与 HPA 不在 F1 范围内。

## 2. HTTP 与 gRPC 契约

- POST /v1/chat/completions 接受 Bearer Key。上游使用独立凭据。只向预配置地址发送请求。缺失或无效凭据返回 401。
- 支持 model、messages、tools、max_tokens、stream、stream_options.include_usage。model 必须存在，messages 非空，支持 system、user、assistant、tool，保留 tool_call_id、tool_calls、函数参数字符串和 assistant 的 null content。文本以 UTF-8 JSON 传输。v1 只支持单个候选、文本及函数工具。未支持的功能明确返回 400。限制请求体为 1 MiB，超限返回 413。
- 非流式保留 choices[].message、finish_reason 和可用的 usage。上游使用实际模型名，对外使用配置别名。不得将缺失 usage 填成实测零值。
- 流式按 SSE 事件边界处理 data 和 [DONE]，保留增量 tool_calls 与可选 usage 尾帧。首个合法事件之前检查上游状态并允许返回 JSON 错误。已提交响应后若上游出错，能写时发送 data 携带 error 对象并结束，禁止补发成功 [DONE]。意外 EOF 计入失败。禁止自动重试。逐事件 Flush，限制单事件大小及下游单次写等待时间。
- GET /healthz 返回进程存活。GET /readyz 表示配置加载完毕、调度器已启动且未进入排空：就绪返回 200 JSON（如 `{"status":"ready"}`），调度器关闭或进入排空后返回 503 JSON（如 `{"status":"not_ready"}`）。两者不要求 Bearer 鉴权、不占入口 Handler 名额、不入调度队列、不取 Lease 也不调用后端，并沿用通用 `X-Request-ID`。Gateway 的 `/readyz` 只反映本进程调度生命周期，不因 Worker 尚未完成首次健康探测、暂时离线、瞬时满载、排队已满、正在排空或 GPU 保护暂停而失败；单池忙或暂时无后端不摘除整个网关。Worker 管理端口的 `/readyz` 依据本地 `accepting_requests` 返回 200/503。GET /metrics 仅内部开放。
- 非流式错误形如 {"error":{"message":"queue full","type":"overload","code":"queue_full"}}。所有响应带 X-Request-ID，由网关生成唯一内部 ID。

| 状态 | 原因 |
|---|---|
| 400 / 404 / 413 | 请求或预算不合法、模型不存在、请求体过大 |
| 429 | 队列满、入口并发达到限额或上游限流 |
| 502 | 上游响应格式错误、上游凭据配置错误 |
| 503 | 无可用实例、资源保护、停止接收 |
| 504 | 排队或执行超时 |
| 500 | 网关内部未预期错误 |

客户端断开只记录 cancelled。上游拒绝时保留有意义的错误类别，不泄露上游响应原文。网关不重放业务请求、不保存对话历史、不执行工具。工具调用仅验证协议字段的转换与透传，使用仓库内合成报文即可。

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

## 3. 调度与生命周期

入口先限制活跃 Handler，拒绝时不等待名额。每池由一个调度循环串行维护队列、任务归属及容量。仅在原子预留成功后启动执行任务。容量未就绪时禁止通过新建 goroutine 等待后端。每个请求使用独立取消上下文，流式和非流式共享生命周期。

    Received → Queued → Running → [Streaming] → Completed
    Received → Rejected
    Queued → Cancelled / Expired
    Running / Streaming → Failed / Cancelled / Expired

- 队列长度 Q ≤ Qmax。每个实例运行数 Ri ≤ Ci。每池运行总数 ≤ min(池上限, 可派发实例容量之和)，该条件在每次新增派发时检查。摘除或降容后保留旧任务账目，禁止超额增派，不抢占执行中的请求。
- 每池配置 `default_max_tokens` 和 `max_output_tokens`，启动时校验 0 < 默认值 ≤ 上限。默认值初设为 远程池 2048、普通本地聊天 1024、Mock 512。上限按目标模型设置。仅当客户端省略字段时使用默认值。显式值须为不超过池上限的正整数，否则返回 400，不静默截断。Gateway 仅解析一次生效值，RPC 和实际模型请求保持一致。
- 每池使用单层有界 FIFO。按池和实例的并发余量派发，排队时不占执行名额。
- 请求预算从入口计时，取调用上下文和网关配置中较早的截止时间。远程池初值总超时 14 秒、最长排队 2 秒，其他池单独配置。HTTP 客户端超时不自动传递到服务端，须监听连接取消。
- 取消和派发竞争时再次检查 ctx。排队取消不触发上游。执行取消关闭上游响应体，执行协程退出后统一归还容量。终态、指标结算、释放各一次。远端实际停止计算须另行观测。
- SIGTERM 先置未就绪，拒绝新请求，未派发任务返回 503，在途任务限时排空，超时取消并等待退出。进程排空预算小于 Pod 终止宽限期。

## 4. 实例与 GPU

只在同一池内按最少在途数选取健康、有余量的实例，平局轮转。接到可用性故障后隔离实例，连续两次健康探测成功后恢复，当前请求不做重放。没有健康节点快速返回 503，全部健康节点繁忙则排队。
 
### Worker 注册与连接

每个实例复用一个 grpc.ClientConn，关联稳定实例 ID，集群使用 Pod UID。连接建立后检查标准 gRPC Health 及 GetStatus，每秒刷新，连续两次正常后接流，超过 5 秒无有效状态则停派。

**单网关调度规则**：每个 Worker 的占用只看 Gateway 的 `local_reserved`。按此值做最少在途排序，并在同一调度循环或临界区内检查实例上限和池上限并预留。多个池若共享同一实例，实例账目必须共享。释放后立即重新评估等待任务，无需等待下一次轮询。

- GetStatus 的 `max_concurrency` 提供实例上限。`active_requests` 仅用于监控与对账，禁止参与排序、扣减名额、覆盖本地计数或阻止派发。持续偏差结合采样时间、取消与执行退出记录排查，单个差值不能证明泄漏。
- `accepting_requests` 只表示执行器就绪且未排空、未触发资源保护。瞬时满载时仍为 true，Health 和 readiness 保持正常。Worker 在执行前独立检查真实并发，竞争失败返回 CAPACITY_FULL，不隔离实例。
- 回归场景：容量 4，远端快照为 4，本地四个任务已结束且预留归零。保持快照不变，下一请求必须在刷新前派发。此时若 Worker 实际仍满，由 Worker 拒绝。

满载仍然健康，不能因瞬时繁忙从服务发现中摘除。默认禁用主动空闲 ping，若调优则客户端间隔不得小于服务端允许的最小值，双方明确空闲许可。
 
启用保护的 Ollama Worker 显式绑定 GPU UUID。优先使用 NVML，支持 nvidia-smi 回退和对照测试。未开启时无需 GPU。采样失败不刷新有效时间。显存占比 ≥90% 暂停新派发，≤85% 恢复，中间保持原状态。每秒采样，启用保护后无首个有效样本或样本超过 5 秒视为不可用。Gateway 按状态快照做预筛，Worker 执行前按最新本地样本复核。远程和 Mock 池不读取宿主 GPU。暂停只阻止新推理，不中断已接收请求。保护不保证避免 OOM。

## 5. 可观测性

Prometheus 按配置中的池、操作、有限状态和原因分类。禁用请求 ID、用户输入和任意模型字符串作标签。OTel 从 HTTP 入口覆盖调度等待、上游请求、首内容事件及结束。Grafana 展示以下各项。

| 指标 | 口径 |
|---|---|
| requests_total / rejected_total | 入口请求总数、按原因统计的拒绝数 |
| queue_depth / inflight | 排队数、运行数 |
| mock_worker_active_requests | 每个 Mock Worker 正在执行的请求数，空闲时为零 |
| queue_wait_seconds | 入队至派发或出队，按结果区分 |
| ttft_seconds | 入口至第一个非空文本增量，不含角色帧。纯工具流另记首工具增量 |
| stream_outcomes_total | completed、cancelled、expired、failed，与 HTTP 状态分开 |
| gpu_memory_ratio / gpu_sample_age_seconds | 本地显存占比及样本年龄 |
 
Gateway 与 Worker 使用 otelgrpc 和一致的 TraceContext 传播配置。分别统计 RPC 建流、首个有效内容和整个 Recv 生命周期，成功必须读到合法终帧和正常 EOF。Worker 暴露活跃执行数、过载拒绝、显存保护和执行耗时。验收时同一条 Trace 能串联入口、排队、gRPC Client、Server 与执行器。

- Gateway 通过独立内部管理端口 `INFERGATE_GATEWAY_ADMIN_ADDR`（默认 `127.0.0.1:9092`，禁止与 `INFERGATE_GATEWAY_HTTP_ADDR` 相同）提供 `GET /metrics`，公开业务端口严禁暴露 `/metrics`。Worker 复用已有管理端口 `INFERGATE_WORKER_ADMIN_ADDR`（默认 `:9091`）提供 `GET /metrics`、内部 `GET /readyz` 与仅接受回环请求的幂等 `GET /drain`（preStop 通过 `worker drain` 子命令触发，见 F1 约定）。
- OpenTelemetry 通过 `INFERGATE_OTEL_ENABLED`（默认 `false`）、`INFERGATE_OTEL_EXPORTER_OTLP_ENDPOINT`（启用时默认 `127.0.0.1:4317`，明文 OTLP gRPC）、`INFERGATE_OTEL_SERVICE_NAME`（默认 `infergate-gateway` / `infergate-worker`）与 `INFERGATE_OTEL_SAMPLE_RATIO`（默认 `1.0`，范围 `[0, 1]`）配置；未启用时不连接外部收集器。`otelgrpc` 仅传播 W3C `TraceContext`，过滤 `/grpc.health.v1.Health/` 与 `GetStatus` 探测噪声；流式增量通过首内容/首工具 Span Event 记录，不为每个 token 创建独立 Span。
- **当前实现差异**：Gateway 的 `gateway.chat_completions` 根 Span 目前仍在请求解析、鉴权与入口限流之后创建，因此这些早期拒绝路径暂无根 Span；目标仍为从 HTTP 入口完整覆盖。详见 [ISSUES.md](ISSUES.md) 的 R1-05，后续在不改变契约目标的前提下补齐。

### 本地 pprof 诊断（D3.1）

Gateway 与 Worker 独立开关，默认关闭且不创建诊断监听器或服务协程。显式启用时只允许独立的回环地址监听器和专用 ServeMux，分别指定端口：

| 进程 | 环境变量 | 默认值 | 校验与用途 |
|---|---|---|---|
| Gateway | `INFERGATE_GATEWAY_PPROF_ENABLED` | `false` | 仅允许 `true`/`false`；启用时才创建独立诊断监听器与服务协程 |
| Gateway | `INFERGATE_GATEWAY_PPROF_ADDR` | `127.0.0.1:6060` | 必须为显式回环 IP:port；拒绝通配地址、非回环 IP、主机名、空主机、非法端口及与公开 HTTP/管理 HTTP 端口冲突 |
| Worker | `INFERGATE_WORKER_PPROF_ENABLED` | `false` | 仅允许 `true`/`false`；启用时才创建独立诊断监听器与服务协程 |
| Worker | `INFERGATE_WORKER_PPROF_ADDR` | `127.0.0.1:6061` | 必须为显式回环 IP:port；拒绝通配地址、非回环 IP、主机名、空主机、非法端口及与管理 HTTP/gRPC 端口冲突 |

- **隔离与暴露**：使用 `net/http/pprof` 标准库 Handler，零新增依赖；启用时使用独立 Listener 与专用 ServeMux，显式注册 `Index`/`Cmdline`/`Profile`/`Symbol`/`Trace` 与 named profile。导入 `net/http/pprof` 默认向 `http.DefaultServeMux` 注册路由的副作用不得扩散：业务 Gin 路由与管理 ServeMux 绝不复用 `DefaultServeMux`。业务 API、管理端口、Compose、Service、Ingress 均不暴露 `/debug/pprof/`，诊断端口不得通过 Compose、Service 或 Ingress 发布。
- **生命周期**：启动失败回收已创建监听器与共享资源；正常停机与采样期间停机均须有界退出，诊断服务收到停机信号后立即关闭连接并释放端口，不等待长时间 CPU profile 完成，不拖延业务排空。

使用本地 Mock 与合成输入，记录进程、提交、负载和采样窗口。CPU 用于定位热点，heap 对比存活内存，goroutine 对比阻塞位置。原始 profile 留在本地，仓库只保留脱敏摘要。一次峰值不能证明泄漏，需比较重复负载和排空后状态。

D3.1 验收记录见 [docs/verification/D3.1.md](verification/D3.1.md)，其中提供 E1 可直接复用的采集与分析命令；E1 单独运行性能基准。

## 6. Kubernetes 必验收

kind + kube-prometheus-stack + ServiceMonitor + prometheus-adapter + autoscaling/v2。固定一个 Gateway，不配置 Gateway HPA。仅对 mock-llm-worker Deployment 扩缩。每 Pod 独立处理 4 个并发请求，网关池上限 16。

1. Prometheus 每 5 秒抓取一次。Adapter 按 namespace、pod 返回即时 Gauge，不用 rate 或 3 分钟聚合窗口。Worker 暴露 mock_worker_active_requests Gauge，空闲时仍输出 0。每个 Worker Pod 由 ServiceMonitor 单独抓取，Adapter 映射 namespace 和 pod，按 Pod 返回唯一值。用 custom.metrics.k8s.io 查询确认值与 Worker 日志一致。
2. HPA 使用 Pods 类型指标 mock_worker_active_requests，AverageValue 为 3，最少 1、最多 4。指标来自被扩容的 Worker。Gateway 队列深度仅作对照。缩容稳定窗口设为 120 秒。
3. Gateway 以只读、命名空间级 EndpointSlice list/watch 发现目标 Service 的就绪地址，按 Pod UID 区分实例，使用 client-go 的 EndpointSlice SharedInformer，启动等待缓存同步，断线后由客户端库恢复监听和必要的重新列举。回调只入队，后台按缓存全量聚合目标 Service 的切片并幂等更新实例，处理增删改与重复事件。禁止手写原始 Watch 循环或在回调中阻塞拨号。每个新增就绪副本增加 4 个可派发名额。终止中或未就绪节点立即停发，旧请求保留计数直到完成。先从可选集合移除，再等待在途归零后关闭连接。Worker 的 preStop（exec `worker drain` 经回环管理端口）触发排空，readiness 失败并拒绝新 RPC，SIGTERM 进入限时 GracefulStop，超时调用 Stop。
4. 以固定间隔约 14 RPS、Mock 每次处理 1 秒持续施压 240 秒，对比固定单副本和 HPA。采集副本数、每 Pod 指标及完成量、排队 P95、拒绝率、成功吞吐。扩容目标 1→4，观察新增 Pod 真实接流。停止施压后等待缩回 1，检查在途任务的终态。记录实际时间线，未达到目标按失败排查。
5. 按实际就绪与接流时间分段。1→2→3→4 为参考轨迹，记录实际变化，不要求固定轮数。扩容过渡期单列 429、504，不能从总失败率剔除。四副本均接流且前期积压消退后统计稳态，窗口不足则延长施压并记录原因。与同等时长单副本窗口比较成功吞吐及排队 P95，报告样本量。确定性流量下稳态拒绝率目标为零，非零时排查抖动、排队和容量，不把理论容量当作保证。停压后另计缩容时间，确认两端在途、队列与预留均归零。
6. 提交可重建集群的脚本、固定版本清单、受限 RBAC、资源 requests/limits、探针、压测与清理命令。结论限定为模拟 Worker 水平扩缩，不外推到物理 GPU。

F1、F2 与 F3 的固定版本、部署清单与验收记录分别见 [docs/verification/F1.md](verification/F1.md)、[docs/verification/F2.md](verification/F2.md) 与 [docs/verification/F3.md](verification/F3.md)。F2 采用轻量 kube-prometheus-stack 与 prometheus-adapter、复用 Worker Service 的 ServiceMonitor（每 5 秒抓取 Pod 9091）、仅 `mock_worker_active_requests` 的即时 Gauge 规则与 `autoscaling/v2` HPA（仅 mock-llm-worker，1–4 副本，AverageValue 3，缩容稳定窗口 120 秒）；Worker 层核对使用原始 `/metrics` 与 gRPC `GetStatus`（现有 Worker 日志没有逐请求活跃计数）。F2 验收时仅观察到 1→2→3 扩容，完整的 1→4→1 对照实验由 F3 完成，结果与边界见 F3 记录。

## 7. 明确排除

Rust、自研 BPE、Python 转发、代理微批、Iris、Redis、数据库、消息队列、管理后台、多网关共享配额、网关 HPA 均不进入 v1。旧版 [压测报告](https://github.com/Li-PengSheng/Distri-Inference-Sidecar/blob/main/docs/benchmarks.md) 中 501→66 是 Sidecar 到 Python 的 HTTP 调用次数，不能写成 GPU 吞吐提升。
