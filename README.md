# InferGate

用 Go 构建的推理网关，面向聊天请求和 OpsDesk 多轮工具调用。核心问题是有限容量下如何排队、拒绝和取消请求，以及怎样验证两端最终都释放了资源。

**v1.0.1 是设计基线。** 当前处于 A1 前的准备阶段，尚无可运行服务或实测性能数据。最新进度见 [docs/ROADMAP.md](docs/ROADMAP.md)。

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

只有 Gateway 排队。Worker 独立执行并发硬上限。每个 Worker 实例只启用一种执行器。v1 限定单 Gateway，Kubernetes 扩缩容实验仅针对 Mock Worker。

## 本地开发

在 Debian WSL 的仓库根目录运行。项目通过 [mise.toml](mise.toml) 固定 Go 1.27.5，单一 Module 路径为 `github.com/Li-PengSheng/InferGate`。首次使用时先检查项目配置，确认可信后再执行 `mise trust`。工具已安装时可跳过安装。

```bash
cd ~/code/InferGate
mise install
mise exec -- go version
mise exec -- go env GOOS GOARCH CGO_ENABLED
```

预期 Go 版本为 go1.27.5，GOOS 为 linux。A1 建立 go.mod 后运行以下检查。竞态检测需要支持的平台、启用 cgo 和可用的 C 编译器。

```bash
mise exec -- go vet ./...
mise exec -- go test ./...
mise exec -- go test -race ./...
```

## 开发入口

- [项目手册](docs/InferGate-Handbook.md) 解释架构、取舍和实验目标。
- [技术规格](docs/SPEC.md) 定义 A1 配置、接口与失败行为。
- [开发路线](docs/ROADMAP.md) 记录任务顺序与验收进度。
- [协作约定](AGENTS.md) 规定 Git 操作、审查和完成标准。
- [Gemini 入口](GEMINI.md) 说明开发流程与交审格式。
