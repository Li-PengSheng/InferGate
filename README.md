# InferGate

用 Go 构建的大模型推理网关，面向交互式聊天请求与 OpsDesk 多轮工具调用。核心工程目标是让有限推理容量下的排队、拒绝、取消、故障隔离和扩缩容行为可观测、可测试，并验证网关与 Worker 两端资源最终都能可靠归还。

**设计基线：v1.0.1。** 最新任务进度与验收状态见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 当前状态（A1 已验收，A2 待审核）

### 已完成（A1 已合并 `568a4b1`）

- 单 Go Module 初始化（`github.com/Li-PengSheng/InferGate`，Go 1.27.5）。
- 两个独立进程入口：`cmd/gateway` 与 `cmd/worker`，可分别单独启动和停止，互不依赖。
- 环境变量配置加载与启动校验（`internal/config`）：区分未设置与显式空值、校验 IPv4/IPv6/空主机地址与端口范围、校验正整数容量及 Worker 双地址冲突。
- HTTP 进程存活检查（`GET /healthz` 返回 `200 OK` JSON，不伪造 `/readyz`）与 `SIGINT`/`SIGTERM` 有限时间优雅停机（`internal/httpserver`）。
- 单元测试、双进程真实 TCP 集成测试、`Makefile` 与 GitHub Actions 基础 CI。

### 本次新增（A2 范围，待审查验收）

- **Protobuf 协议契约**：[api/proto/inference/v1/inference.proto](api/proto/inference/v1/inference.proto)（`package inference.v1`），定义 `InferenceService`（`Generate`、`GenerateStream`、`GetStatus`）与全套消息结构。
- **字段存在性语义**：`Message.content`、`DeltaChunk.role`、`DeltaChunk.content`、`Usage` 三个 token 计数以及 `StatusResponse` 的 GPU 显存与采样时间均使用 proto3 `optional`，严格区分缺失与显式零值/空串；工具 Schema 与参数以原始 JSON 字符串保存。
- **Buf v2 工程化与离线生成**：[buf.yaml](buf.yaml) 与 [buf.gen.yaml](buf.gen.yaml)，通过 [mise.toml](mise.toml) 固定本地工具版本，离线生成 [gen/inference/v1/](gen/inference/v1/)（禁止手改生成物）。
- **Protobuf 二进制往返测试**：[tests/proto/inference_test.go](tests/proto/inference_test.go) 覆盖 `TestMissingUsagePreservesPresence`、`TestToolCallNullContentRoundTrip`、UTF-8 文本保真、工具定义、流式 `oneof` 分片与 `StatusResponse` 快照。
- **协议校验与 CI 集成**：`Makefile` 新增 `proto-lint`、`proto-gen`、`proto-check`（临时目录隔离比对）、`proto-breaking`，并纳入 `make check` 与 [.github/workflows/ci.yml](.github/workflows/ci.yml)。

### 尚未实现（后续阶段）

- `A3`–`A4`：Worker gRPC 服务、标准 Health 与 Mock 执行器、Gateway Gin 接入及 `/v1/chat/completions`。
- `B1`–`B3`：SSE 流式转发、Ollama 接入、远程兼容 API 直连与全链路取消传播。
- `C1`–`C4`：单层有界队列、工作量预算、优先级老化与并发回收压测。
- `D1`–`D3`：NVML 显存保护、动态状态刷新与最少在途路由、Prometheus / OTel / Jaeger 可观测性。
- `E1`–`F3`：对照实验与 kind + Prometheus Adapter + Worker HPA 扩缩容验收。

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

只有 Gateway 排队，Worker 独立执行并发硬上限；v1 限定单 Gateway，Kubernetes 扩缩容实验仅针对 Mock Worker。

## 开发环境（WSL Debian + mise）

在 Debian WSL 仓库根目录运行。项目通过 [mise.toml](mise.toml) 统一固定开发与代码生成工具链版本（无需单独安装 `protoc`），Module 路径为 `github.com/Li-PengSheng/InferGate`：

| 工具 | 固定版本（`mise.toml`） | 用途 |
|---|---|---|
| `go` | `1.27.5` | Go 编译器与测试工具链（`GOOS=linux`，`CGO_ENABLED=1`） |
| `buf` | `1.76.0` | Protobuf lint、breaking 检查与离线代码生成 |
| `protoc-gen-go` | `1.36.12` | 生成 Go Protobuf 消息代码（与 `google.golang.org/protobuf v1.36.12` 对齐） |
| `protoc-gen-go-grpc` | `1.6.2` | 生成 Go gRPC 客户端/服务端接口代码 |

首次使用前先检查 `mise.toml` 并在确认可信后执行 `mise trust`：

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
├── .github/
│   └── workflows/
│       └── ci.yml                  # GitHub Actions CI（由 mise.toml 安装工具并复用 make check）
├── api/
│   └── proto/
│       └── inference/
│           └── v1/
│               └── inference.proto # inference.v1 内部 RPC 协议契约源文件
├── cmd/
│   ├── gateway/
│   │   ├── main.go                 # Gateway 进程入口与启动装配
│   │   └── main_test.go            # Gateway 配置失败与端口占用启动测试
│   └── worker/
│       ├── main.go                 # Worker 进程入口与启动装配
│       └── main_test.go            # Worker 配置失败与端口占用启动测试
├── docs/
│   ├── InferGate-Handbook.md       # 项目手册与设计原理
│   ├── ROADMAP.md                  # 阶段任务与实时进度
│   └── SPEC.md                     # 行为契约与配置/协议规格
├── gen/
│   └── inference/
│       └── v1/
│           ├── inference.pb.go     # Buf 生成的 Protobuf 消息代码（禁止手改）
│           └── inference_grpc.pb.go# Buf 生成的 gRPC 接口代码（禁止手改）
├── internal/
│   ├── config/
│   │   ├── gateway.go              # Gateway 环境变量加载与校验
│   │   ├── gateway_test.go         # Gateway 配置表驱动测试
│   │   ├── validate.go             # 地址、端口、正整数与规范化辅助校验
│   │   ├── worker.go               # Worker 环境变量加载与校验
│   │   └── worker_test.go          # Worker 配置表驱动测试
│   └── httpserver/
│       ├── server.go               # 公共标准库 HTTP /healthz 与优雅停机生命周期
│       └── server_test.go          # 确定性排空、停机超时与监听错误测试
├── tests/
│   ├── integration/
│   │   ├── race_disabled.go        # 非 -race 构建标记
│   │   ├── race_enabled.go         # -race 构建标记（同步为真实子进程开启 -race）
│   │   └── startup_test.go         # 双进程真实 TCP 启动、健康检查与 SIGTERM 集成测试
│   └── proto/
│       └── inference_test.go       # inference.v1 Protobuf 二进制往返与存在性测试
├── AGENTS.md
├── GEMINI.md
├── Makefile
├── buf.gen.yaml
├── buf.yaml
├── go.mod
├── go.sum
└── mise.toml
```

## 环境变量配置（A1 契约）

A1 仅支持使用环境变量覆盖内置默认值，不读取 `.env` 或 YAML，也不支持热更新。未设置变量时使用默认值；**显式赋值为空字符串**、端口不在 `1–65535`、容量非十进制正整数或溢出 `int`、或 Worker 两个监听地址相同时，进程会直接报错并以非零退出码退出（仅指出出错字段，不打印完整配置）。

| 进程 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| Gateway | `INFERGATE_GATEWAY_HTTP_ADDR` | `:8080` | Gateway HTTP 监听地址（`host:port`，支持空主机、IPv4、带方括号 IPv6） |
| Gateway | `INFERGATE_GATEWAY_MAX_HANDLERS` | `64` | 入口活跃 Handler 上限（A1 仅启动期校验，C1 接入限流） |
| Worker | `INFERGATE_WORKER_ADMIN_ADDR` | `:9091` | Worker 管理 HTTP 监听地址 |
| Worker | `INFERGATE_WORKER_GRPC_ADDR` | `:50051` | Worker gRPC 监听地址（A1 仅校验格式与地址冲突，A3 启动监听） |
| Worker | `INFERGATE_WORKER_MAX_CONCURRENCY` | `4` | 单实例本地硬并发上限（A1 仅启动期校验，A3 接入限流） |

## 协议开发与代码生成（A2）

修改 [api/proto/inference/v1/inference.proto](api/proto/inference/v1/inference.proto) 后，统一使用 Buf 重新校验与生成，禁止手工编辑 `gen/inference/v1/` 下的文件：

```bash
# 检查协议 lint 规则
mise exec -- make proto-lint

# 重新生成 Go Protobuf / gRPC 代码（工具安装后支持完全离线执行）
mise exec -- make proto-gen

# 在隔离临时目录重新生成并比对 gen/，检测修改、删除或多余文件
mise exec -- make proto-check

# 在存在历史协议基线后（例如 A2 合并 main 后），显式指定基线执行兼容性检查
mise exec -- make proto-breaking PROTO_BREAKING_AGAINST='.git#branch=main'
```

## 运行与健康检查

### 启动进程

```bash
# 终端 1：启动 Gateway（默认 :8080）
mise exec -- make run-gateway

# 终端 2：启动 Worker（默认管理 HTTP :9091）
mise exec -- make run-worker
```

或者先编译再运行独立二进制：

```bash
mise exec -- make build
./bin/gateway
./bin/worker
```

### curl 健康检查示例

```bash
curl -i http://127.0.0.1:8080/healthz
# HTTP/1.1 200 OK
# Content-Type: application/json; charset=utf-8
# {"status":"ok","service":"gateway"}

curl -i http://127.0.0.1:9091/healthz
# HTTP/1.1 200 OK
# Content-Type: application/json; charset=utf-8
# {"status":"ok","service":"worker"}
```

> 说明：`/healthz` 仅表示进程存活与 HTTP 监听正常，不代表业务调度就绪；`/readyz` 在引入调度器与执行器前不伪造成功（返回 `404`）。

向任一进程发送 `SIGINT`（`Ctrl+C`）或 `SIGTERM` 会触发有限时间（默认 5 秒）的优雅停机，正常退出码为 `0`。

## Makefile 与测试构建命令

在仓库根目录通过 `mise exec -- make <target>` 运行：

| 目标 | 作用 |
|---|---|
| `make help` | 列出所有可用目标 |
| `make fmt` | 使用 `gofmt -w` 格式化手写 Go 源码（排除 `gen/` 与 `bin/`） |
| `make fmt-check` | 检查源码格式，不修改文件，未格式化或语法错误时返回非零 |
| `make proto-lint` | 执行 `buf lint` |
| `make proto-gen` | 执行 `buf generate` 更新 `gen/` |
| `make proto-check` | 在临时目录生成并与 `gen/` 完整比对（不覆盖工作区） |
| `make proto-breaking` | 对比 `PROTO_BREAKING_AGAINST` 显式基线执行 `buf breaking` |
| `make mod-check` | 执行 `go mod tidy -diff` 检查依赖一致性 |
| `make vet` | 执行 `go vet ./...` |
| `make test` | 执行 `go test -count=1 ./...`（禁用缓存） |
| `make race` | 执行 `go test -race -count=1 ./...`（禁用缓存，集成测试子进程同步启用 `-race`） |
| `make build` | 编译输出 `bin/gateway` 与 `bin/worker` |
| `make check` | 依次执行 `fmt-check`、`proto-lint`、`proto-check`、`mod-check`、`vet`、`test`、`race`、`build` |
| `make run-gateway` | 运行 `go run ./cmd/gateway` |
| `make run-worker` | 运行 `go run ./cmd/worker` |

## CI 检查说明

[.github/workflows/ci.yml](.github/workflows/ci.yml) 在以下事件触发：

- `pull_request`（目标分支 `main`）
- `push`（目标分支 `main`）
- `workflow_dispatch`（手动触发）

CI 在 `ubuntu-latest` 上使用最小权限 `contents: read`，通过 `jdx/mise-action@v5` 直接依据 [mise.toml](mise.toml) 安装固定版本的 `go`、`buf`、`protoc-gen-go`、`protoc-gen-go-grpc`（避免本地与 CI 维护两套版本号），校对 `mise.toml` 与 `go.mod` 的 Go 版本一致后直接复用 `make check` 执行全套协议、代码质量、测试与构建校验。

## 相关文档

- [项目手册](docs/InferGate-Handbook.md)：整体架构、设计取舍与实验说明。
- [技术规格](docs/SPEC.md)：A1/A2 契约、HTTP/gRPC 协议与调度规格。
- [开发路线](docs/ROADMAP.md)：Phase 1–6 任务顺序与实时验收进度。
- [协作约定](AGENTS.md)：本地 Git 自动化提交、Go 中文注释规范、审查分级与完成标准。
- [Gemini 入口](GEMINI.md)：主开发流程与交审格式。
