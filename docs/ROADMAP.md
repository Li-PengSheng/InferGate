# InferGate v1.0.1｜双进程开发路线

20 个有效开发日为估算。以下均为待实施任务。按编号推进，每项以可重复测试或实测记录验收。范围见 SPEC.md，协作约定见 [AGENTS.md](../AGENTS.md)。

## Phase 1 · Day 1–4 · 双进程与 Unary RPC

- [x] A1 建立单 Go Module、cmd/gateway 和 cmd/worker。分别读取配置，验证地址和容量，提供进程健康检查。两个二进制可单独启动和响应 SIGTERM。（已验收合并：`568a4b1`）
- [x] A2 使用 proto3 optional 保留 content 与 usage 计数存在性。编写 inference.v1 契约、Buf 配置和可重复生成命令。验证中文、换行、空内容、函数参数 JSON 的 Protobuf 往返。
- [x] A3 Worker 注册 Generate、GetStatus 和标准 Health，提供可控时延的 Mock 执行器与本地硬并发限制。饱和时立即返回带原因的 ResourceExhausted。
- [x] A4 Gateway 接入 Gin、静态鉴权和模型映射。真实 TCP 跑通 HTTP → gRPC → Mock，核对文本原文和 400、404、429、503、504 映射。

## Phase 2 · Day 5–7 · 流式与应用联调

- [ ] B1 GenerateStream 转 SSE。覆盖切分工具参数、缺失 usage、终帧后错误、首帧前失败、中途断流、慢读及正常 [DONE]。
- [ ] B2 Worker 对接 Ollama，Gateway 直连远程兼容 API。验证 Worker 离线时远程池仍可用。分别保留本地文本流及 OpsDesk 工具调用、工具回填和最终回复记录。
- [ ] B3 测试客户端断开与截止时间传播。观察 Gateway RPC 结束、Worker 执行退出、上游 HTTP 关闭，分别核对两端占用归零。

## Phase 3 · Day 8–11 · 调度与回收

- [ ] C1 Gateway 单层有界队列、入口限制、池与实例容量预留。阻塞 Worker，填满队列，下一请求快速拒绝。
- [ ] C2 覆盖排队超时、取消与派发竞争、在途任务排空、超时强停。核对终态唯一和两端各自只释放一次。
- [ ] C3 验证 max_tokens 按池默认值、显式覆盖、超限拒绝及预留与执行值一致。实现 FIFO、FIFO 加预算、优先级老化加预算三套配置。可控时钟验证超额拒绝、严格队首等待和老化任务获得下一次足够容量。
- [ ] C4 重复并发测试并运行 go test -race ./...。验证队列、在途、预留量归零，记录资源峰值与失败种子。

## Phase 4 · Day 12–14 · 资源、路由与观测

- [ ] D1 Worker 假 Reader 回放 84%、91%、88%、85%、采样过期、恢复。另行验证真实 NVML 采样，无需制造 OOM。
- [ ] D2 按 local_reserved 唯一计量调度占用，验证旧满载快照不阻塞派发、满载仍允许接流。维护每实例 ClientConn、Health、GetStatus 和最少在途路由。两个静态 Worker 验证状态过期、过载、故障隔离与恢复，确认无重复执行。
- [ ] D3 Compose 集成 Prometheus、Grafana、OTel、Jaeger。保存一条可区分排队、RPC、首内容和生成的跨进程 Trace，核对流中途失败计数。

## Phase 5 · Day 15–17 · 实验与联调

固定提交、硬件、模型、输入轨迹、随机种子、到达速率和超时。每组至少三次，分列成功、拒绝、失败、超时、取消。保留原始数据、复现命令与退化样本。

- [ ] E1 背压实验。隔离 Mock 环境中比较直接并发、仅限队列、完整背压。保持 Worker 容量一致，记录两端在途峰值、goroutine、堆内存、成功吞吐和恢复时间。压测端设硬上限。
- [ ] E2 混合长短负载对比三种调度配置。两类请求各报 P95、最大等待、成功吞吐及超时率。单独分析预算影响与优先级老化的合并影响。
- [ ] E3 注入超时、503、Worker 退出、流中断及批量取消。核实 Mock 实际停止、容量归还与故障恢复。
- [ ] E4 OpsDesk 经远程池执行 15 例，区分协议成功与诊断质量，注明真实模型和合成工具观测。引用旧压测写放弃代理微批的决策记录。

## Phase 6 · Day 18–20 · Kubernetes 必验收

- [ ] F1 kind 部署单 Gateway 和 Worker Deployment。配置命名空间级只读 RBAC、资源限制、探针和排空。手动扩缩，验证 client-go EndpointSlice SharedInformer 缓存同步、重连和幂等更新、连接池更新及终止 Pod 停派。
- [ ] F2 使用 5 秒抓取和按 Pod 即时 Gauge。安装 kube-prometheus-stack、ServiceMonitor 和 prometheus-adapter。逐层核对 mock_worker_active_requests、Pod 标签、Custom Metrics API 与 HPA 当前值。空闲应返回零。
- [ ] F3 以 14 RPS 施压 240 秒，分列过渡期 429/504 与四副本稳态拒绝率，目标为零，必要时延长稳态观测。按 SPEC.md 第 6 节执行固定单副本与 HPA 对照。记录 1→4→1 目标与实际时间线、各 Pod 完成量、排队 P95、成功吞吐、拒绝率和缩容中断情况。提交一键部署、复现、清理命令及 README。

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
