# InferGate 开发路线与验收记录

行为契约见 [SPEC](SPEC.md)，架构导读见 [InferGate-Handbook](InferGate-Handbook.md)，问题记录见 [ISSUES](ISSUES.md)。本文件维护任务编号、勾选状态、关键提交与验收依据；D1 的真实 NVIDIA GPU 实验仍待验证，因此保持未勾选。

## Sprint 1 · 显存保护与多节点路由

- [ ] D1 显存保护。先用 Fake Reader 验证 84% → 91% → 88% → 85%、无首样本、过期和恢复，再接入 Worker 的 Unary、Stream 与 GetStatus。验证满载、资源暂停和排空的区别，采样器可退出，Mock 和未启用保护的 CPU 路径无需 GPU。记录真实设备上同一 UUID 的 NVML、nvidia-smi 采样耗时与 Ollama 请求。真机不可用时记录待验，允许独立的 D2 开发。
  - **软件实现与离线验收状态**：实现提交 `fd19509`（采用官方 `github.com/NVIDIA/go-nvml v0.13.5-1` 与单所有者有界停机模型）；离线验收已通过 `mise exec -- make check`、`CGO_ENABLED=0` 构建/测试及 `internal/gpuguard`、`cmd/worker`、`internal/worker`、`internal/grpcserver`、`tests/integration` 的定向 `-race`/重复验证；证据见 [docs/verification/D1.md](verification/D1.md) 与 [docs/ISSUES.md](ISSUES.md)（`D1-01`–`D1-03`）。**待验项**：当前主机无物理 NVIDIA GPU，真实设备下同一 UUID 的 NVML 与 `nvidia-smi` 读数/耗时对照、真实 Ollama GPU 推理及高水位暂停/低水位恢复待在 NVIDIA 硬件环境补测。
- [x] D2 静态多 Worker。复用 Scheduler 选出的 Lease.InstanceID，按实例复用 ClientConn，普通与流式请求都发给实际预留节点。双 Mock 验证最少在途、平局轮转、单节点故障隔离、连续两次探测成功恢复、全部不可用快速 503、全忙排队、请求不重放。远程池独立。
  - **验收记录**：最终实现提交 `59ba402`；通过 `mise exec -- make check`、`go test -race -count=5 ./internal/workerclient/... -run 'TestProber'`、`go test -race -count=5 ./internal/scheduler/... -run 'D2|Availability|Stale|Expiry|P1_'`、`go test -count=1 ./tests/integration/... -run 'D2|MultiWorker'` 验收；证据见 [docs/verification/D2.md](verification/D2.md) 与 [docs/ISSUES.md](ISSUES.md)（`D2-01`–`D2-04` 已关闭，`D2-05` 后来在 C2/C4 清理）。
- [x] C2 / C4 合并回归。复用 B3、C1 及停机测试，执行 make check 和 go test -race ./...，重复验证取消与派发竞争、排队超时、排空和强停。核对终态唯一、两端各释放一次、等待和在途归零。仅修复有证据的缺口。
  - **验收记录**：最终提交 `d7e4c0d`；完成 `C2-01`–`C2-10` 与 `C4-01`–`C4-10` 合并可靠性回归、清理 `D2-05` 与仅测试使用的生产导出方法、补全有限合并取消双进程用例，并新增可选 `make race-fast`（默认 `make check` 与 CI 不变）；证据见 [docs/verification/C2-C4.md](verification/C2-C4.md) 与 [docs/ISSUES.md](ISSUES.md)。D1 真实硬件实验仍待验。

## Sprint 2 · 观测与诊断

- [x] D3 Compose 启动 Gateway、Mock Worker、Prometheus、Grafana 和 Jaeger。按 SPEC 第 5 节核对八项核心指标、显存状态和跨进程 Trace。注入一次首帧后断流，确认 HTTP 状态与流终态可区分。
  - **验收记录**：最终源码提交 `12021ab`；通过 `mise exec -- make check` 与 `docker compose config --quiet`；证据见 [docs/verification/D3.md](verification/D3.md) 与 [docs/ISSUES.md](ISSUES.md)（D3-01–D3-06 已关闭）。D3.1 后续单独完成。
- [x] D3.1 为两个 Go 进程加入按需开启的本地 pprof。验证默认关闭、隔离监听、采集和停机。用相同 Mock 负载记录一次 CPU 热点、堆和 goroutine 的基线与恢复情况，E1 复用该流程。
  - **验收记录**：最终实现提交 `6f799e3`、停机测试修正 `a30b5b8`；通过 `mise exec -- make check` 与 `git diff --check`；证据见 [docs/verification/D3.1.md](verification/D3.1.md)。D1 真机待验状态保留。

## Sprint 3 · 背压实验与 Kubernetes 弹性

- [x] E1 隔离 Mock 下对比直接并发、仅限等待、完整背压。固定执行容量与到达轨迹，限制压测端并发，记录成功吞吐、拒绝率、排队 P95、两端在途峰值、堆、goroutine 及恢复时间。性能基准与开启 CPU 采样的诊断轮分开。
  - **验收记录**：压测工具 `ffca039`、清理 `e8e2df4`、离线恢复分析 `468c581`、记录同步 `7124a7c`；随后独立补充 B′ 对照（`QueueCapacity=512`，运行 HEAD `0c85e1e`），未与 A/B/C 混为同一批次。通过 `mise exec -- make check`、`git diff --check` 与 `api/`/`gen/` 零变更核对；证据见 [docs/verification/E1.md](verification/E1.md)。原始数据保留在仓库外 `verification-data/InferGate/E1`（301 个文件，`SHA256SUMS` 校验通过，未提交 Git）；HTTP 429 主动拒绝与 HTTP 504 排队超时分别统计，恢复按 1s 稳定确认窗口判定。
- [x] F1 kind 部署单 Gateway 与 Mock Worker。用 EndpointSlice 增删实例，复用 D2 连接和调度账目。验证新 Pod 接流、终止节点停派、在途排空及发现恢复。
  - **验收记录**：关键实现与修复提交包括 `9c84373`（连接失败与停派顺序）、`1f62d80`（EndpointSlice 冲突与重复地址）、`c61011b`（同步失败归因）、`22e2b23`（`/drain` 回环限制）及最终实现 `89ba141`；通过 `mise exec -- make check` 与 `api/`/`gen/` 零变更核对；证据见 [docs/verification/F1.md](verification/F1.md)。kind 验收覆盖 `1→2→4→2→1→0→1`、Pod 删除重建、Unary/Stream 与逐 Pod 指标；已知边界：IPv4 限制、真实网络断线未验证（仅 fake client 覆盖重连）、preStop 通过清单/同命令/缩容行为交叉验证。原始证据保留在仓库外 `verification-data/InferGate/F1` 与 `F1-review-fixes`（均未提交 Git，`SHA256SUMS` 校验通过）。
- [x] F2 ServiceMonitor、Prometheus Adapter 与每 Pod 的 mock_worker_active_requests。逐层核对原始指标、自定义指标 API 和 HPA 读数，空闲 Pod 返回零。
  - **验收记录**：部署资产 `97e8b5c`、Prometheus CR finalizer 清理修复 `c3def50`、验收文档 `db7f10f`、namespace 归属与就绪判定保护修复 `1efe3e2`；通过 `mise exec -- make check` 与 `api/`/`gen/`/`go.mod`/`go.sum` 零变更核对；证据见 [docs/verification/F2.md](verification/F2.md) 与 [docs/ISSUES.md](ISSUES.md)（F2-01/F2-04/F2-05）。原始证据保留在仓库外 `verification-data/InferGate/F2` 与 `F2-review-fixes`（均未提交 Git，`SHA256SUMS` 校验通过）。F2 验收仅覆盖 1→2→3 扩容与短时读数，完整的 1→4→1 对照由 F3 完成。
- [x] F3 按 SPEC 第 6 节对比固定单副本与 Worker HPA。记录实际扩缩时间线、各 Pod 完成量、排队 P95、拒绝率与成功吞吐。1→4→1 是目标。提交复现和清理命令、原始数据位置、README 与架构取舍。
  - **验收记录**：实验工具 `e5d9bf7`、验收文档 `13953cc`、回归测试 `d96c382`、证据与文档同步 `c8c1b85`；通过 `git diff --check`、`api/`/`gen/`/`go.mod`/`go.sum` 零变更核对与 `mise exec -- make check`。A（固定单 Worker、无 HPA）全程 968/3360 成功、2392 个 504 `queue_timeout`；B（HPA）实际 `1→2→3→4→1`，全程 3171/3360 成功、189 个 504（全部在过渡期），稳态窗口 2607/2607 成功、14.009 成功/s（A 同窗口 744/2607、3.995/s）；B 四个 Pod 的 `unary|ok` 完成量为 866/828/769/708，停压后自动缩回 1 且缩容后 Unary/SSE 验证通过；`local_reserved` 归零由 `inflight` 直接观测、调度器不变量与回归测试共同证明。证据见 [docs/verification/F3.md](verification/F3.md)，原始与派生证据保留在仓库外 `verification-data/InferGate/F3`（302 个文件，`SHA256SUMS` 301/301 校验通过，未提交 Git）。仅验证 Kind + Mock，不代表真实 GPU 推理或生产集群。

E3 故障场景并入 Sprint 1 和 D3，E4 取舍见[项目手册](InferGate-Handbook.md)；不设 M0 全仓重构；C3 工作量预算/优先级老化与 E2 调度策略对照留待后续评估。保留已有 `max_tokens` 校验、请求超时、FIFO 和容量预留。

## 已验收历史

### Phase 1 · Day 1–4 · 双进程与 Unary RPC

- [x] A1 建立单 Go Module、cmd/gateway 和 cmd/worker。分别读取配置，验证地址和容量，提供进程健康检查。两个二进制可单独启动并响应 SIGTERM。（合并提交 `568a4b1`）
- [x] A2 使用 proto3 optional 保留 content 与 usage 计数存在性。编写 inference.v1 契约、Buf 配置和可重复生成命令。验证中文、换行、空内容、函数参数 JSON 的 Protobuf 往返。
- [x] A3 Worker 注册 Generate、GetStatus 和标准 Health，提供可控时延的 Mock 执行器与本地硬并发限制。饱和时立即返回带原因的 ResourceExhausted。
- [x] A4 Gateway 接入 Gin、静态鉴权和模型映射。真实 TCP 跑通 HTTP → gRPC → Mock，核对文本原文和 400、404、429、503、504 映射。

### Phase 2 · Day 5–7 · 流式与模型后端接入

- [x] B1 GenerateStream 转 SSE。覆盖切分工具参数、缺失 usage、终帧后错误、首帧前失败、中途断流、慢读及正常 [DONE]。
- [x] B2 Worker 对接 Ollama，Gateway 直连远程兼容 API。验证 Worker 离线时远程池仍可用。保留本地文本流、远程普通与流式响应的脱敏记录。工具字段使用合成报文验证。
- [x] B3 测试客户端断开与截止时间传播。观察 Gateway RPC 结束、Worker 执行退出、上游 HTTP 关闭，分别核对两端占用归零。

### Phase 3 · Day 8–11 · 调度与回收

- [x] C1 Gateway 单层有界队列、入口限制、池与实例容量预留。阻塞 Worker，填满队列，下一请求快速拒绝。（合并提交 `53a16bd`）
