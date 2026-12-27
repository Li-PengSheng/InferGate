# InferGate

用 Go 构建的大模型推理网关，面向交互式聊天请求与 OpsDesk 多轮工具调用。核心工程目标是让有限推理容量下的排队、拒绝、取消、故障隔离和扩缩容行为可观测、可测试，并验证网关与 Worker 两端资源最终都能可靠归还。

**设计基线：v1.0.1。** 最新任务进度与验收状态见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 当前状态（A1–A2 已验收，A3 待审核）

### 已完成（A1 `568a4b1`、A2 `5b7c584` 已合并 `main`）

- 单 Go Module 初始化（`github.com/Li-PengSheng/InferGate`，Go 1.27.5）与 `cmd/gateway` / `cmd/worker` 双进程启动骨架。
- 环境变量配置校验（`internal/config`）、HTTP `/healthz` 进程存活检查与优雅停机（`internal/httpserver`）。
- `inference.v1` Protobuf 协议契约（[api/proto/inference/v1/inference.proto](api/proto/inference/v1/inference.proto)）、Buf v2 离线代码生成（[gen/inference/v1/](gen/inference/v1/)）与二进制往返测试（[tests/proto/inference_test.go](tests/proto/inference_test.go)）。
- `Makefile` 与 GitHub Actions CI（[.github/workflows/ci.yml](.github/workflows/ci.yml)）。

### 本次新增（A3 范围，待审查验收）

- **Worker 非阻塞并发准入（`internal/worker`）**：基于 `sync.Mutex` + 整型计数器实现无等待、无第二层队列的本地硬并发限制；瞬时满载不改变 `accepting_requests`；每个已获取名额通过唯一 `sync.Once` 释放闭包在执行器实际退出后归还；`INFERGATE_WORKER_MAX_CONCURRENCY` 校验收紧至 `[1, math.MaxInt32]`。
- **可控时延 Mock 执行器（`internal/backend`）**：通过 `INFERGATE_WORKER_MOCK_DELAY`（默认 `1s`）与可取消 `time.Timer` 模拟推理耗时，响应 RPC Context 取消与 deadline，原样回显最后一条 `user` 消息的 UTF-8 文本，`finish_reason` 为 `"stop"`，`usage` 保持缺失，不输出文本内容到日志。
- **gRPC 服务与结构化错误（`internal/grpcserver`）**：实现 `Generate`（Unary）与 `GetStatus`（`GenerateStream` 保持 `Unimplemented`）；满载立即返回 `ResourceExhausted` + `google.rpc.ErrorInfo{reason: "CAPACITY_FULL"}`；Mock 模式报告 `GPU_GUARD_STATE_DISABLED` 且 GPU 可选字段缺失。
- **Worker 双端口生命周期与标准 gRPC Health（`cmd/worker`）**：同时运行管理 HTTP（`:9091`）与内部 gRPC（`:50051`，注册 `""` 与 `inference.v1.InferenceService` 标准 Health）；任一端口绑定失败自动清理另一 Listener；任一服务意外退出自动停机另一端；`SIGINT`/`SIGTERM` 按停新准入 → Health 置 `NOT_SERVING` → 共享停机预算内并发排空 HTTP/gRPC → 超时 `grpc.Server.Stop` 强制终止执行器的顺序退出。
- **全套单元、并发与真实 TCP 集成测试**：覆盖 `TestSaturatedWorkerRemainsAccepting`、100 协程争抢容量 4 峰值校验、执行器退出前不提前释放名额，以及双进程真实 TCP `Generate` / `GetStatus` / `Health` / 取消 / 超时 / 满载 / 排空 / 强停测试。

### 尚未实现（后续阶段）

- `A4`：Gateway 接入 Gin、静态鉴权、模型映射与 HTTP → gRPC → Mock 联调。
- `B1`–`B3`：`GenerateStream` 转 SSE、Ollama 接入、远程兼容 API 直连与端到端取消传播。
- `C1`–`C4`：Gateway 单层有界队列、工作量预算、优先级老化与并发回收压测。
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
│   ├── gateway/{main.go, main_test.go}
│   └── worker/{main.go, main_test.go}          # Worker 管理 HTTP + gRPC 双服务装配与停机协调
├── docs/{InferGate-Handbook.md, ROADMAP.md, SPEC.md}
├── gen/inference/v1/{inference.pb.go, inference_grpc.pb.go}
├── internal/
│   ├── backend/{mock.go, mock_test.go}         # 可取消确定性回显 Mock 执行器
│   ├── config/{gateway.go, gateway_test.go, validate.go, worker.go, worker_test.go}
│   ├── grpcserver/{server.go, server_test.go}  # Generate / GetStatus RPC 与结构化错误映射
│   ├── httpserver/{server.go, server_test.go}  # 公共 HTTP /healthz 与优雅停机
│   └── worker/{admission.go, admission_test.go, executor.go} # 非阻塞并发准入与 Unary 接口
├── tests/
│   ├── integration/{race_disabled.go, race_enabled.go, startup_test.go, worker_grpc_test.go}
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

## 环境变量配置（A1–A3）

仅支持通过环境变量覆盖内置默认值，不读取 `.env` 或 YAML，不支持热更新。显式空值、非法地址/端口、越界容量或非法时长均会在启动期直接报错并非零退出（仅报告出错字段，不打印完整配置）。

| 进程 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| Gateway | `INFERGATE_GATEWAY_HTTP_ADDR` | `:8080` | Gateway HTTP 监听地址（`host:port`） |
| Gateway | `INFERGATE_GATEWAY_MAX_HANDLERS` | `64` | 入口活跃 Handler 上限（启动期校验，C1 接入限流） |
| Worker | `INFERGATE_WORKER_ADMIN_ADDR` | `:9091` | Worker 管理 HTTP 监听地址（`GET /healthz`） |
| Worker | `INFERGATE_WORKER_GRPC_ADDR` | `:50051` | Worker 内部 gRPC 监听地址（`InferenceService` + 标准 `Health`） |
| Worker | `INFERGATE_WORKER_MAX_CONCURRENCY` | `4` | 单实例本地硬并发执行上限，范围 `[1, 2147483647]` |
| Worker | `INFERGATE_WORKER_MOCK_DELAY` | `1s` | Mock 执行器单次模拟推理时延（非负 Go duration，如 `0s`/`100ms`/`1s`） |
| Worker | `INFERGATE_WORKER_ID` | 启动期自动生成 | 可选稳定实例 ID（同一进程生命周期内固定不变） |
| Worker | `INFERGATE_WORKER_SHUTDOWN_TIMEOUT` | `5s` | `SIGINT`/`SIGTERM` 后管理 HTTP 与 gRPC 共享的排空停机预算（须 `> 0`） |

## 运行与验证

### 启动进程

```bash
# 终端 1：启动 Gateway（默认 :8080）
mise exec -- make run-gateway

# 终端 2：启动 Worker（默认管理 HTTP :9091，内部 gRPC :50051，Mock 时延 1s）
mise exec -- make run-worker

# 或调整 Mock 时延与并发上限后启动编译产物
mise exec -- make build
INFERGATE_WORKER_MAX_CONCURRENCY=4 INFERGATE_WORKER_MOCK_DELAY=100ms ./bin/worker
```

### curl 存活检查示例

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

并发与真实 TCP 重复测试：

```bash
mise exec -- go test -race -count=50 ./internal/worker/...
mise exec -- go test -race -count=10 ./internal/grpcserver/...
mise exec -- go test -count=10 ./tests/integration/...
```

## CI 检查说明

[.github/workflows/ci.yml](.github/workflows/ci.yml) 在 `pull_request`（`main`）、`push`（`main`）及 `workflow_dispatch` 触发，使用最小权限 `contents: read`，通过 `jdx/mise-action@v5` 按 [mise.toml](mise.toml) 安装统一工具链后直接复用 `make check`。

## 相关文档

- [开发问题记录](docs/ISSUES.md) 收录待处理问题、根因分析与回归用例。

- [项目手册](docs/InferGate-Handbook.md)：整体架构、设计取舍与实验说明。
- [技术规格](docs/SPEC.md)：A1–A3 契约、HTTP/gRPC 协议与调度规格。
- [开发路线](docs/ROADMAP.md)：Phase 1–6 任务顺序与实时验收进度。
- [协作约定](AGENTS.md)：本地 Git 自动化提交、Go 中文注释规范、审查分级与完成标准。
- [Gemini 入口](GEMINI.md)：主开发流程与交审格式。
