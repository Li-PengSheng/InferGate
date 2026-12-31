# InferGate v1.0.1｜春招交付路线

**接手入口**　沿用 [C1 快照 53a16bd](https://github.com/Li-PengSheng/InferGate/commit/53a16bd652b192867b687bf7f3b329373dbb9445) 的代码与历史。下方第一项依赖满足的未勾选任务为当前工作。只交办文档或审查时不启动实现。行为见 [SPEC](SPEC.md)，分工和 Git 操作见 [AGENTS](../AGENTS.md)。

目标用三个 Sprint 完成可演示的推理网关。7–10 个有效开发日是排期估算，实机和集群结果单独记录。每次仅推进一个编号。完成后在对应任务下写入验收提交、命令、结果、未验项和证据位置，随后更新勾选状态。新对话先核对实际分支与 HEAD。

## Sprint 1 · 显存保护与多节点路由（预计 2–3 天）

- [ ] D1 显存保护。先用 Fake Reader 验证 84% → 91% → 88% → 85%、无首样本、过期和恢复，再接入 Worker 的 Unary、Stream 与 GetStatus。验证满载、资源暂停和排空的区别，采样器可退出，Mock 和未启用保护的 CPU 路径无需 GPU。记录真实设备上同一 UUID 的 NVML、nvidia-smi 采样耗时与 Ollama 请求。真机不可用时记录待验，允许独立的 D2 开发。
  - **软件实现与离线验收状态（已通过 GPT 第二轮复核，真机待验故保持未勾选；允许独立推进 D2）**：复核提交 `fd19509`（采用官方 `github.com/NVIDIA/go-nvml v0.13.5-1` 与单所有者有界停机模型）；离线验收已运行 `mise exec -- make check`、`CGO_ENABLED=0 mise exec -- go build ./... && CGO_ENABLED=0 mise exec -- go test -count=1 ./internal/gpuguard/...` 及 `internal/gpuguard`(30x)、`cmd/worker`(20x)、`internal/worker`(20x)、`internal/grpcserver`(10x) `-race` 与 `tests/integration`(5x, `-run 'D1|GPU'`) 全部通过；证据见 [docs/verification/D1.md](verification/D1.md) 与 [docs/ISSUES.md](ISSUES.md)（`D1-01`–`D1-03`）。**待验项**：当前主机无物理 NVIDIA GPU，真实 NVIDIA 设备下同一 UUID 的 NVML 与 `nvidia-smi` 读数/耗时对照、真实 Ollama GPU 推理及高水位暂停/低水位恢复待在 NVIDIA 硬件环境补测。
- [x] D2 静态多 Worker。复用 Scheduler 选出的 Lease.InstanceID，按实例复用 ClientConn，普通与流式请求都发给实际预留节点。双 Mock 验证最少在途、平局轮转、单节点故障隔离、连续两次探测成功恢复、全部不可用快速 503、全忙排队、请求不重放。远程池独立。
  - **验收记录**：最终复核提交 `59ba402`，已通过 GPT 最终审查与 `mise exec -- make check`、`go test -race -count=5 ./internal/workerclient/... -run 'TestProber'`、`go test -race -count=5 ./internal/scheduler/... -run 'D2|Availability|Stale|Expiry|P1_'`、`go test -count=1 ./tests/integration/... -run 'D2|MultiWorker'` 全量验收；证据见 [docs/verification/D2.md](verification/D2.md) 与 [docs/ISSUES.md](ISSUES.md)（`D2-01`–`D2-04` 已关闭，`D2-05` 留待 C2/C4 维护）。
- [x] C2 / C4 合并回归。复用 B3、C1 及停机测试，执行 make check 和 go test -race ./...，重复验证取消与派发竞争、排队超时、排空和强停。核对终态唯一、两端各释放一次、等待和在途归零。仅修复有证据的缺口。
  - **验收记录**：最终复核提交 `d7e4c0d`，已完成 `C2-01`–`C2-10` 与 `C4-01`–`C4-10` 合并可靠性回归、清理 `D2-05` 及仅测试使用的生产导出方法、有限合并兼容取消双进程用例、新增可选 `make race-fast`（保持默认 `make check` 与 CI 不变），并通过 GPT 审查与 `mise exec -- make check` 全量验收；证据见 [docs/verification/C2-C4.md](verification/C2-C4.md) 与 [docs/ISSUES.md](ISSUES.md)（Sprint 1 软件部分已完成，D1 真实 NVIDIA 硬件实验仍待验故 D1 保持未勾选）。

## Sprint 2 · 观测与诊断（预计 2 天）

- [x] D3 Compose 启动 Gateway、Mock Worker、Prometheus、Grafana 和 Jaeger。按 SPEC 第 5 节核对八项核心指标、显存状态和跨进程 Trace。注入一次首帧后断流，确认 HTTP 状态与流终态可区分。
  - **验收记录**：最终源码提交 `12021ab`，已通过 GPT 最终源码复审、`mise exec -- make check` 与 `docker compose config --quiet`，并本地 `--no-ff` 合并至 `main`；证据见 [docs/verification/D3.md](verification/D3.md) 与 [docs/ISSUES.md](ISSUES.md)（D3-01–D3-06 已关闭）。保留 D1 真机待验状态，D3.1 未勾选。
- [x] D3.1 为两个 Go 进程加入按需开启的本地 pprof。验证默认关闭、隔离监听、采集和停机。用相同 Mock 负载记录一次 CPU 热点、堆和 goroutine 的基线与恢复情况，E1 复用该流程。
  - **验收记录**：最终实现提交 `6f799e3`、停机测试修正 `a30b5b8`；已通过 GPT 最终复审、`mise exec -- make check`、`git diff --check 6774948...HEAD`，并本地 `--no-ff` 合并至 `main`；证据见 [docs/verification/D3.1.md](verification/D3.1.md)。保留 D1 真机待验状态，不提前进入 E1。

## Sprint 3 · 背压实验与 Kubernetes 弹性（预计 3–4 天）

- [x] E1 隔离 Mock 下对比直接并发、仅限等待、完整背压。固定执行容量与到达轨迹，限制压测端并发，记录成功吞吐、拒绝率、排队 P95、两端在途峰值、堆、goroutine 及恢复时间。性能基准与开启 CPU 采样的诊断轮分开。
  - **验收记录**：压测工具提交 `ffca039`、清理 `e8e2df4`、离线恢复分析 `468c581`、复审文档 `7124a7c`（B′ 为第一轮审查后独立补充，运行 HEAD `0c85e1e`）；已通过 GPT 最终复审、`mise exec -- make check`、`git diff --check 36dcc46...HEAD` 与 `api/`/`gen/` 零变更核对，并本地 `--no-ff` 合并至 `main`；证据见 [docs/verification/E1.md](verification/E1.md)。A/B/B′/C 原始结果保留；HTTP 429 主动拒绝与 HTTP 504 排队超时分别统计；恢复按 1s 稳定确认窗口判定。原始数据持久化于仓库外 `/home/lmy/verification-data/InferGate/E1`（301 个文件，`SHA256SUMS` 301/301 校验通过，未提交 Git）。保留 D1 真机待验状态；未进入 F1。
- [x] F1 kind 部署单 Gateway 与 Mock Worker。用 EndpointSlice 增删实例，复用 D2 连接和调度账目。验证新 Pod 接流、终止节点停派、在途排空及发现恢复。
  - **验收记录**：第一阶段 `729c6a7`、`6922133`、`f950608`、`fadb2a2`、`ecad588`、`f98e37f`、`9c84373`、`c111fa1`；第二阶段 `807ee27`、`ef171cb`、`ff95847`、`05e6a46`、`9e034da`、`2443a46`、`3a594d8`、`084e9bb`、`7754309`；第一轮审查修复 `1f62d80`、`c61011b`、`22e2b23`；文档 `9e1f232`、`4e2d8d9`、`a4bb643`、`89ba141` 及收尾同步。实现 HEAD `89ba141` 已通过 GPT 最终源码复审、`mise exec -- make check`、`git diff --check aedeeb0...HEAD` 与 `api/`/`gen/` 零变更核对，并本地 `--no-ff` 合并至 `main`；收尾仅文档变更。证据见 [docs/verification/F1.md](verification/F1.md)。两份原始证据保留且未提交 Git：`/home/lmy/verification-data/InferGate/F1`（96 个文件，`SHA256SUMS` 校验通过）与 `/home/lmy/verification-data/InferGate/F1-review-fixes`（50 个文件，`SHA256SUMS` 校验通过）。保留 D1 真机待验；F1 限定 IPv4，watch 真实断网未验证（仅 fake client 覆盖重连恢复），preStop 成功执行以清单/同命令/缩容行为交叉验证而非 kubelet 日志；未进入 F2。
- [x] F2 ServiceMonitor、Prometheus Adapter 与每 Pod 的 mock_worker_active_requests。逐层核对原始指标、自定义指标 API 和 HPA 读数，空闲 Pod 返回零。
  - **验收记录**：部署资产 `97e8b5c`、finalizer 清理修复 `c3def50`、验收文档 `db7f10f`、第一轮审查修复 `1efe3e2`、复审文档 `46b255a` 及收尾文档。F2 已通过 GPT 第二轮复审与用户验收，按收尾流程合并至 `main`；`git diff --check` 与 `api/`/`gen/`/`go.mod`/`go.sum` 零变更核对通过，`mise exec -- make check` 已在 `db7f10f` 通过（收尾提交仅文档，未重复本地全量测试或 kind 实验）。证据见 [docs/verification/F2.md](verification/F2.md)：原始验收证据 `/home/lmy/verification-data/InferGate/F2`（110 个文件）与第一轮审查修复证据 `/home/lmy/verification-data/InferGate/F2-review-fixes`（82 个文件），`SHA256SUMS` 均校验通过且未提交 Git。F2 仅验证 1→2→3 扩容与短时读数，未等待完整 120s 缩容、未执行 F3 的 1→4→1 实验；F2 验收时 D1 真机待验且 F3 尚未勾选。
- [x] F3 按 SPEC 第 6 节对比固定单副本与 Worker HPA。记录实际扩缩时间线、各 Pod 完成量、排队 P95、拒绝率与成功吞吐。1→4→1 是目标。提交复现和清理命令、原始数据位置、README 与架构取舍。
  - **验收记录**：实验工具 `e5d9bf7`、验收文档 `13953cc`、第一轮审查修复的回归测试 `d96c382` 与文档 `c8c1b85` 及最终收尾同步。已通过 GPT 第二轮复审（P1-01、P2-01、P2-02 全部关闭，无新增阻塞问题）与用户正式验收，按收尾流程合并至 `main`；`git diff --check`、`api/`/`gen/`/`go.mod`/`go.sum` 零变更核对与合并前 `mise exec -- make check` 通过（收尾仅文档，未重复 kind 实验）。A（固定单 Worker、无 HPA）全程 968/3360 成功、2392 个 504 `queue_timeout`；B（HPA）实际 1→2→3→4→1，全程 3171/3360 成功、189 个 504（全部在过渡期），稳态窗口 2607/2607 成功、14.009 成功/s（A 同窗口 744/2607、3.995/s）；B 四个 Pod 的 `unary|ok` 完成量为 866/828/769/708，停压后自动缩回 1 且 T07 Unary/SSE 通过；`local_reserved` 归零由 `inflight` 直接观测、调度器不变量和回归测试共同证明。证据见 [docs/verification/F3.md](verification/F3.md)：原始/派生证据 `/home/lmy/verification-data/InferGate/F3`（302 个文件，`SHA256SUMS` 301/301 校验通过，未提交 Git）。保留 D1 真机待验状态。

E3 故障场景并入 Sprint 1 和 D3。E4 取舍见[项目手册](InferGate-Handbook.md)。不设 M0 全仓重构。C3 工作量预算与优先级老化、E2 调度策略对照留待春招后评估。保留已有 max_tokens 校验、请求超时、FIFO 和容量预留。

## 已验收历史

### Phase 1 · Day 1–4 · 双进程与 Unary RPC

- [x] A1 建立单 Go Module、cmd/gateway 和 cmd/worker。分别读取配置，验证地址和容量，提供进程健康检查。两个二进制可单独启动和响应 SIGTERM。（已验收合并：`568a4b1`）
- [x] A2 使用 proto3 optional 保留 content 与 usage 计数存在性。编写 inference.v1 契约、Buf 配置和可重复生成命令。验证中文、换行、空内容、函数参数 JSON 的 Protobuf 往返。
- [x] A3 Worker 注册 Generate、GetStatus 和标准 Health，提供可控时延的 Mock 执行器与本地硬并发限制。饱和时立即返回带原因的 ResourceExhausted。
- [x] A4 Gateway 接入 Gin、静态鉴权和模型映射。真实 TCP 跑通 HTTP → gRPC → Mock，核对文本原文和 400、404、429、503、504 映射。

### Phase 2 · Day 5–7 · 流式与模型后端接入

- [x] B1 GenerateStream 转 SSE。覆盖切分工具参数、缺失 usage、终帧后错误、首帧前失败、中途断流、慢读及正常 [DONE]。
- [x] B2 Worker 对接 Ollama，Gateway 直连远程兼容 API。验证 Worker 离线时远程池仍可用。保留本地文本流、远程普通与流式响应的脱敏记录。工具字段使用合成报文验证。
- [x] B3 测试客户端断开与截止时间传播。观察 Gateway RPC 结束、Worker 执行退出、上游 HTTP 关闭，分别核对两端占用归零。

### Phase 3 · Day 8–11 · 调度与回收

- [x] C1 Gateway 单层有界队列、入口限制、池与实例容量预留。阻塞 Worker，填满队列，下一请求快速拒绝。（合并提交 53a16bd）
