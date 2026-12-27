# InferGate

用 Go 构建的大模型推理网关，面向交互式聊天请求与 OpsDesk 多轮工具调用。核心工程目标是让有限推理容量下的排队、拒绝、取消、故障隔离和扩缩容行为可观测、可测试，并验证网关与 Worker 两端资源最终都能可靠归还。

**设计基线：v1.0.1。** 最新任务进度与验收状态见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 当前状态（A1–A3 已验收，A4 待审核）

### 已完成（A1 `568a4b1`、A2 `5b7c584`、A3 `109f6c4` 已合并 `main`）

- 单 Go Module 初始化（`github.com/Li-PengSheng/InferGate`，Go 1.27.5）与 `cmd/gateway` / `cmd/worker` 双进程启动骨架。
- 环境变量配置校验（`internal/config`）、HTTP `/healthz` 进程存活检查与优雅停机（`internal/httpserver`）。
- `inference.v1` Protobuf 协议契约（[api/proto/inference/v1/inference.proto](api/proto/inference/v1/inference.proto)）、Buf v2 离线代码生成（[gen/inference/v1/](gen/inference/v1/)）与二进制往返测试（[tests/proto/inference_test.go](tests/proto/inference_test.go)）。
- Worker 非阻塞并发准入（`internal/worker`）、可取消确定性回显 Mock 执行器（`internal/backend`）、`Generate`/`GetStatus` gRPC 服务与结构化错误（`internal/grpcserver`），以及管理 HTTP + gRPC 双端口共享停机预算协调（`cmd/worker`）。
- `Makefile` 与 GitHub Actions CI（[.github/workflows/ci.yml](.github/workflows/ci.yml)）。

### 本次新增（A4 范围，待审查验收）

- **Gateway 配置扩展（`internal/config`）**：新增必填 `INFERGATE_GATEWAY_API_KEY`（无默认密钥，绝不写入日志或透传上游）、静态 Worker 拨号地址（拒绝空主机与通配地址）、模型别名与上游模型名映射、`default_max_tokens`/`max_output_tokens`（`<= math.MaxInt32`）与请求总超时配置。
- **Gin 非流式接入层（`internal/gateway`、`cmd/gateway`）**：基于 `gin.New()` 复用既有 `internal/httpserver.Serve`（关闭尾斜杠自动重定向、启用统一 404/405 JSON 错误），提供免鉴权免限流的 `GET /healthz` 与业务接口 `POST /v1/chat/completions`（不伪造 `/readyz`）。实现网关独立 `X-Request-ID`、安全脱敏 Panic Recovery、唯一静态 Bearer 常量时间鉴权（401，拒绝重复/歧义 Header）、非阻塞入口 Handler 并发限制（429）、`1 MiB` 请求体硬限制（413）及 `ResponseController.SetReadDeadline` 慢请求体读超时约束（504）。
- **严格 DTO 校验与 Protobuf 双向转换（`internal/gateway`）**：外部 JSON 与生成 Protobuf 解耦；解码前拒绝非法原始 UTF-8 字节与未配对 JSON UTF-16 代理项（400，保留合法 `U+FFFD` 与合法代理对）；区分 `max_tokens` 省略（套用池默认值）与显式 `null`/非法类型/越界（400）；`stream=true` 明确返回 400（说明 B1 尚未支持）；原样保留 UTF-8 中文、换行、空格、Emoji、显式空串 `""`、`assistant` 无文本 `null`、`tool_calls` 原始 JSON `arguments`、`tools` 参数 schema 及可选 `usage`；出站恢复配置模型别名。
- **可复用 Worker Unary gRPC 客户端（`internal/workerclient`）**：Gateway 生命周期内复用单个 `grpc.ClientConn`（延迟建连，Worker 离线不影响 Gateway 启动，关闭 `WaitForReady`，无每请求探测或自动重试）；从 HTTP Request Context 派生入口计时的 RPC deadline，客户端取消与超时直达 Worker；停机先排空 HTTP 再关闭 `ClientConn`。
- **结构化错误映射与双进程真实 TCP 集成测试（`tests/integration`）**：按 SPEC 映射 `400/401/404/413/429/500/502/503/504`，区分 Gateway 入口 429 与 Worker `CAPACITY_FULL` 429，并在真实双二进制进程上验证全部 18 项端到端链路与资源归零。

### 尚未实现（后续阶段）

- `B1`–`B3`：流式 `GenerateStream` 转 SSE、真实 Ollama 执行器接入、远程 OpenAI 兼容 API 直连与完整流式取消传播。
- `C1`–`C4`：Gateway 单层有界等待队列、工作量预算、高低优先级老化调度与大规模并发回收压测。
- `D1`–`D3`：NVML GPU 显存保护、多 Worker 动态状态刷新与最少在途路由、Prometheus / OpenTelemetry / Jaeger 可观测性。
- `E1`–`F3`：对照实验与 kind + Prometheus Adapter + Worker HPA 水平扩缩容验收。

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

只有 Gateway 排队，Worker 独立执行并发硬上限；v1 限定单 Gateway，Kubernetes 扩缩容实验仅针对 Mock Worker。当前 A4 仅启用单个静态 Mock 池的直连非流式 Unary 链路，本地开发使用明文 gRPC（仅限受控本机/内网测试环境）。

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
│   └── worker/{main.go, main_test.go}          # Worker 管理 HTTP + gRPC 双服务装配与停机协调
├── docs/{ISSUES.md, InferGate-Handbook.md, ROADMAP.md, SPEC.md}
├── gen/inference/v1/{inference.pb.go, inference_grpc.pb.go}
├── internal/
│   ├── backend/{mock.go, mock_test.go}         # 可取消确定性回显 Mock 执行器
│   ├── config/{gateway.go, gateway_test.go, validate.go, worker.go, worker_test.go}
│   ├── gateway/{dto.go, dto_test.go, early_reject_test.go, errors.go, errors_test.go, limiter.go, limiter_test.go, router.go, router_test.go, slow_body_test.go}
│   ├── grpcserver/{server.go, server_test.go}  # Generate / GetStatus RPC 与结构化错误映射
│   ├── httpserver/{server.go, server_test.go}  # 公共 HTTP /healthz 与优雅停机
│   ├── worker/{admission.go, admission_test.go, executor.go} # 非阻塞并发准入与 Unary 接口
│   └── workerclient/{client.go, client_test.go}# 可复用单实例 Worker gRPC Unary 客户端
├── tests/
│   ├── integration/{gateway_worker_test.go, race_disabled.go, race_enabled.go, startup_test.go, worker_grpc_test.go}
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

## 环境变量配置（A1–A4）

仅支持通过环境变量覆盖内置默认值，不读取 `.env` 或 YAML，不支持热更新。显式空值、非法地址/端口、越界容量或非法时长均会在启动期直接报错并非零退出（仅报告出错字段，不打印完整配置或密钥）。详细校验规则以 [docs/SPEC.md](docs/SPEC.md) 第 1 节为准。

| 进程 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| Gateway | `INFERGATE_GATEWAY_HTTP_ADDR` | `:8080` | Gateway HTTP 监听地址（`host:port`） |
| Gateway | `INFERGATE_GATEWAY_MAX_HANDLERS` | `64` | 入口活跃业务 Handler 非阻塞并发上限 |
| Gateway | `INFERGATE_GATEWAY_API_KEY` | **必填（无默认）** | 静态 Bearer 鉴权密钥（仅可见 ASCII、无空白/逗号/换行；请求须仅携带唯一 `Authorization` Header） |
| Gateway | `INFERGATE_GATEWAY_WORKER_ADDR` | `127.0.0.1:50051` | 静态 Worker gRPC 目标地址（明确 `host:port`，本地明文 gRPC） |
| Gateway | `INFERGATE_GATEWAY_MODEL_ALIAS` | `mock-chat` | 对外暴露的静态模型别名 |
| Gateway | `INFERGATE_GATEWAY_UPSTREAM_MODEL` | `mock` | 转发给 Worker 的实际模型名 |
| Gateway | `INFERGATE_GATEWAY_DEFAULT_MAX_TOKENS` | `512` | 省略 `max_tokens` 时的池默认输出上限（A4 工程初值） |
| Gateway | `INFERGATE_GATEWAY_MAX_OUTPUT_TOKENS` | `4096` | 显式 `max_tokens` 允许上限（`<= 2147483647`） |
| Gateway | `INFERGATE_GATEWAY_REQUEST_TIMEOUT` | `10s` | 从 HTTP 入口计算的端到端请求总超时预算（须 `> 0`） |
| Worker | `INFERGATE_WORKER_ADMIN_ADDR` | `:9091` | Worker 管理 HTTP 监听地址（`GET /healthz`） |
| Worker | `INFERGATE_WORKER_GRPC_ADDR` | `:50051` | Worker 内部 gRPC 监听地址（`InferenceService` + 标准 `Health`） |
| Worker | `INFERGATE_WORKER_MAX_CONCURRENCY` | `4` | 单实例本地硬并发执行上限，范围 `[1, 2147483647]` |
| Worker | `INFERGATE_WORKER_MOCK_DELAY` | `1s` | Mock 执行器单次模拟推理时延（非负 Go duration，如 `0s`/`100ms`/`1s`） |
| Worker | `INFERGATE_WORKER_ID` | 启动期自动生成 | 可选稳定实例 ID（同一进程生命周期内固定不变） |
| Worker | `INFERGATE_WORKER_SHUTDOWN_TIMEOUT` | `5s` | `SIGINT`/`SIGTERM` 后管理 HTTP 与 gRPC 共享的排空停机预算（须 `> 0`） |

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

常见状态码：`400`（参数/JSON 非法或 `stream=true` 尚未支持）、`401`（鉴权失败）、`404`（未知模型别名）、`413`（请求体超过 `1 MiB`）、`429`（Gateway 入口 Handler 满载 `max_handlers_reached` 或 Worker 并发满载 `capacity_full`）、`500`（内部错误）、`502`（上游响应畸形或异常中断）、`503`（Worker 离线或资源保护）、`504`（请求总超时）。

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
- [项目手册](docs/InferGate-Handbook.md)：整体架构、设计取舍与实验说明。
- [技术规格](docs/SPEC.md)：A1–A4 契约、HTTP/gRPC 协议与调度规格。
- [开发路线](docs/ROADMAP.md)：Phase 1–6 任务顺序与实时验收进度。
- [协作约定](AGENTS.md)：本地 Git 自动化提交、Go 中文注释规范、审查分级与完成标准。
- [Gemini 入口](GEMINI.md)：主开发流程与交审格式。
