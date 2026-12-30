# InferGate v1.0.1｜春招版项目手册

InferGate 用 Go 实现推理网关与 gRPC Worker。项目要回答三个问题：请求在什么地方等待，执行容量由谁占用，客户端离开或节点故障后资源如何归还？

## 新对话从这里接手

1. 核对当前分支、HEAD 和工作区。继承已合并的 A1–C1，历史代码和文档可查 [53a16bd](https://github.com/Li-PengSheng/InferGate/tree/53a16bd)。继续在同一仓库开发。
2. 读 [SPEC](SPEC.md) 确认行为，再读 [ROADMAP](ROADMAP.md) 找到首个依赖满足的未勾选任务。只有 ROADMAP 维护进度。检查 [AGENTS](../AGENTS.md) 的协作约定和 [问题记录](ISSUES.md)。
3. 区分已运行的验收、仍需实机验证的目标和未来规划。仅要求审查或更新文档时停止在该范围。开发时一次只做一个编号，交接时给出提交、测试证据和未验证项。

## 一次推理的路径

```mermaid
flowchart TD
    A[HTTP 客户端] --> B[Gateway 鉴权与请求解析]
    B --> C[按模型池 FIFO 等待与预留]
    C -->|本地池| D[gRPC Worker]
    C -->|远程池| E[OpenAI 兼容服务]
    D --> F[本地准入]
    F --> G[Ollama 或 Mock]
    G --> H[Gateway 普通响应或 SSE]
    E --> H
```

以本地池和单个 Worker 均允许 4 个并发、队列长度 16 为例。假设入口还有余量，后端持续阻塞且没人超时，则 4 个请求执行、16 个等待，第 21 个被拒绝。先让一个执行请求结束，观察队首能否立即获得名额。再取消一个等待者，确认它没有进入 Worker。

| 位置 | 负责什么 | 排障时查看 |
|---|---|---|
| cmd/gateway、cmd/worker | 加载配置、装配依赖、管理停机 | 启动参数、退出顺序 |
| internal/gateway | 请求解析、鉴权、入口限制、SSE 输出 | 截止时间、首内容、终态 |
| internal/scheduler | 每池 FIFO、容量预留与 Lease 归还 | 等待数、池在途、实例 local_reserved |
| internal/workerclient、internal/grpcserver | 连接复用、RPC 与取消传播 | 请求实际到达的实例、错误原因 |
| internal/worker、internal/backend | 本地硬并发准入与真实后端执行 | 活跃请求数、响应体关闭、执行结束 |

Gateway 预留和 Worker 执行名额分别结算。排队取消不调用后端，已派发请求退出时归还 Lease。流式请求要读到合法终帧和正常 EOF 才算成功。HTTP 200 后断流仍要记为失败。

## 三个 Sprint 各自解决什么

- **资源与路由**　先用假采样验证显存迟滞和过期，再做真机采样。多 Worker 时按 Lease.InstanceID 选择连接。实例暂时满载可以等待，保护暂停或节点故障时停止新增派发。故障请求不自动重放。
- **观测与诊断**　Grafana 看积压和拒绝，Jaeger 拆分排队、RPC 和执行耗时，pprof 排查具体 Go 进程的 CPU、存活内存与 goroutine。诊断口默认关闭，开启条件见 SPEC 第 5 节。
- **实验与弹性**　先用可控 Mock 对比背压方案，再比较固定副本和 Worker HPA。动态发现必须使新增 Pod 实际接流。Mock 的容量曲线只说明调度系统行为，真实 GPU 和 Ollama 另行验证。

## 取舍与原型证据

| 前身及经验 | v1 决策 | 如何验证 |
|---|---|---|
| [AI Gateway Monitor](https://github.com/Li-PengSheng/ai-gateway-monitor) 已探索 gRPC 流转 SSE，但建流成功不能说明推理完成 | 同时记录首内容、流终态与 HTTP 状态 | 输出一段后断流，HTTP 可为 200，业务必须记失败 |
| [Distri-Inference-Sidecar](https://github.com/Li-PengSheng/Distri-Inference-Sidecar) 的有界 Channel 无法约束已出队的异步工作 | 先预留执行容量再派发 | 阻塞后端并观测等待数和执行峰值 |
| 旧链路中 Go 的字节数组被 JSON 编成 Base64，Python 直接按 UTF-8 解码 | 文本走明确的字符串字段，测试真实网络往返 | 中文、换行、工具参数抵达执行器后语义一致 |
| 旧显存保护使用高低阈值，单次状态可能过期 | 设备绑定、采样新鲜度、Worker 本地复核 | 回放临界值、采样中断和恢复 |
| 旧网关具备自定义 HPA 实验基础 | 只扩实际提供独立处理容量的模拟 Worker | 检查新 Pod 完成数与缩容中断情况 |

[旧 Sidecar 实验](https://github.com/Li-PengSheng/Distri-Inference-Sidecar/blob/main/docs/benchmarks.md)中，代理 HTTP 调用从 501 降至 66，成功请求从 243/500 降至 64/500。第二轮可能受到前轮积压影响，不能据此断言微批必然降低性能。当前选用 FIFO 与执行容量预留，省去 Python 转发、代理微批和自训 BPE。保留已有模型输出上限和超时检查。

## 如何复现与讲解

环境变量、启动与测试命令见 [README](../README.md)。实验记录提交、软硬件、输入、预热、到达速率、窗口、成功与失败分母、原始数据位置。讲解时沿一条请求指出谁获取资源、失败如何返回、谁最终释放，再用一项实测说明设计的收益或限制。
