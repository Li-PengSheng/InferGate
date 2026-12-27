# InferGate

用 Go 构建的大模型推理网关，面向交互式聊天请求与 OpsDesk 多轮工具调用。核心工程目标是让有限推理容量下的排队、拒绝、取消、故障隔离和扩缩容行为可观测、可测试，并验证网关与 Worker 两端资源最终都能可靠归还。

**设计基线：v1.0.1。** 最新任务进度与验收状态见 [docs/ROADMAP.md](docs/ROADMAP.md)。

## 当前状态（A1 范围）

### 已实现（待审查验收）

- 单 Go Module 初始化（`github.com/Li-PengSheng/InferGate`，Go 1.27.5，仅使用标准库）。
- 两个独立进程入口：`cmd/gateway` 与 `cmd/worker`，可分别单独启动和停止，互不依赖。
- 基于环境变量覆盖内置默认值的配置加载与启动校验（`internal/config`）：区分未设置与显式空值、校验 IPv4/IPv6/空主机地址与端口范围、校验正整数容量及 Worker 双地址冲突。
- HTTP 进程存活检查：`GET /healthz` 返回 `200 OK` 与 `application/json; charset=utf-8` 响应；A1 阶段不伪造 `/readyz` 成功。
- `SIGINT` / `SIGTERM` 信号处理、有限时间 HTTP 优雅排空及退出码区分（正常关闭返回 `0`，配置/监听/超时失败返回非零）。
- 单元测试、双进程真实 TCP 集成测试、`Makefile` 与 GitHub Actions 基础 CI（`.github/workflows/ci.yml`）。

### 尚未实现（后续阶段）

- `A2`–`A4`：Protobuf / Buf 契约、Worker gRPC 服务与 Mock 执行器、Gateway Gin 接入及 `/v1/chat/completions`。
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

在 Debian WSL 仓库根目录运行。项目通过 [mise.toml](mise.toml) 固定 Go 版本为 `1.27.5`，Module 路径为 `github.com/Li-PengSheng/InferGate`。首次使用前先检查 `mise.toml` 并在确认可信后执行 `mise trust`。

```bash
cd ~/code/InferGate
mise install
mise current
mise exec -- go version
mise exec -- go env GOOS GOARCH CGO_ENABLED
```

确认输出为 `go version go1.27.5 linux/amd64` 且 `GOOS=linux`、`CGO_ENABLED=1`（`-race` 竞态检测需要 `gcc` 等 C 编译器）。

## 目录结构

```text
.
├── .github/
│   └── workflows/
│       └── ci.yml                  # GitHub Actions 基础 CI（复用 make check）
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
│   └── SPEC.md                     # 行为契约与 A1 配置规格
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
│   └── integration/
│       ├── race_disabled.go        # 非 -race 构建标记
│       ├── race_enabled.go         # -race 构建标记（同步为真实子进程开启 -race）
│       └── startup_test.go         # 双进程真实 TCP 启动、健康检查与 SIGTERM 集成测试
├── AGENTS.md
├── GEMINI.md
├── Makefile
├── go.mod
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

## 运行与健康检查

### 启动进程

在两个终端中分别运行（可通过环境变量覆盖默认端口）：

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
# 检查 Gateway 进程存活
curl -i http://127.0.0.1:8080/healthz
# HTTP/1.1 200 OK
# Content-Type: application/json; charset=utf-8
# {"status":"ok","service":"gateway"}

# 检查 Worker 进程存活
curl -i http://127.0.0.1:9091/healthz
# HTTP/1.1 200 OK
# Content-Type: application/json; charset=utf-8
# {"status":"ok","service":"worker"}
```

> 说明：`/healthz` 仅表示进程存活与 HTTP 监听正常，不代表业务调度就绪；A1 阶段未实现调度器与执行器，`/readyz` 尚未注册（返回 `404`）。

向任一进程发送 `SIGINT`（`Ctrl+C`）或 `SIGTERM` 会触发有限时间（默认 5 秒）的优雅停机，正常退出码为 `0`。

## Makefile 与测试构建命令

在仓库根目录通过 `mise exec -- make <target>` 运行：

| 目标 | 作用 |
|---|---|
| `make help` | 列出所有可用目标 |
| `make fmt` | 使用 `gofmt -w` 格式化手写 Go 源码 |
| `make fmt-check` | 检查源码格式，不修改文件，未格式化时返回非零 |
| `make mod-check` | 执行 `go mod tidy -diff` 检查依赖一致性 |
| `make vet` | 执行 `go vet ./...` |
| `make test` | 执行 `go test ./...`（含双进程真实 TCP 集成测试） |
| `make race` | 执行 `go test -race ./...`（集成测试子进程同样启用 `-race`） |
| `make build` | 编译输出 `bin/gateway` 与 `bin/worker` |
| `make check` | 依次执行 `fmt-check`、`mod-check`、`vet`、`test`、`race`、`build` |
| `make run-gateway` | 运行 `go run ./cmd/gateway` |
| `make run-worker` | 运行 `go run ./cmd/worker` |

重复验证启动与停机稳定性：

```bash
mise exec -- go test -count=10 ./tests/integration/...
```

## CI 检查说明

[.github/workflows/ci.yml](.github/workflows/ci.yml) 在以下事件触发：

- `pull_request`（目标分支 `main`）
- `push`（目标分支 `main`）
- `workflow_dispatch`（手动触发）

CI 在 `ubuntu-latest` 上使用最小权限 `contents: read`，安装与 `go.mod` 一致的 Go 版本并校验其与 [mise.toml](mise.toml) 同步，随后直接复用 `make check` 执行格式、依赖、`go vet`、测试、竞态检测和构建验证（不依赖外部 API、GPU、Docker 或 Kubernetes）。

## 相关文档

- [项目手册](docs/InferGate-Handbook.md)：整体架构、设计取舍与实验说明。
- [技术规格](docs/SPEC.md)：A1 配置契约、HTTP/gRPC 协议与调度规格。
- [开发路线](docs/ROADMAP.md)：Phase 1–6 任务顺序与实时验收进度。
- [协作约定](AGENTS.md)：Git 工作流、Go 中文注释规范、审查分级与完成标准。
- [Gemini 入口](GEMINI.md)：主开发流程与交审格式。
