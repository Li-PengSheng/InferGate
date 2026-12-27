# InferGate 开发问题记录

按任务编号检索。优先记录会改变请求结果、影响资源回收或造成测试误判的问题。行为以 [SPEC](SPEC.md) 为准，进度见 [ROADMAP](ROADMAP.md)。历史记录中的提交号指向引入防护或修复的版本。

## 待处理

### A3-04 · P1 · gRPC 先退出时，管理 HTTP 的排空预算被缩短

**状态**　静态审查发现于 `85b4026`，待复现。位置见 [serveDualWithConfig](../cmd/worker/main.go) 中的 `if forceCtx == nil`。

**触发条件**　管理 HTTP 仍有请求在处理，gRPC 没有在途请求。收到停机信号后，gRPC 立即完成优雅关闭。此时 HTTP 原本还有接近 5 秒的默认排空时间。

**原因与影响**　协调器在 gRPC 结束后立即创建 2 秒的强制回收上下文，并用它等待 HTTP。若 HTTP 需要 3 秒，协调器可能提前执行 Close，导致请求中断和进程报错。当前管理端只有轻量健康检查，正常情况下不易触发。

**建议回归**　用可控 Handler 阻塞一个真实 HTTP 请求，保持 gRPC 空闲。为测试注入短强制预算和较长优雅预算。确认 Listener 关闭后，让请求跨过强制预算但仍在优雅预算内完成，断言 HTTP 200、协调器返回 nil、端口均可重新绑定。再测两端角色互换及真正超时。等待必须有截止时间。

**建议修复**　两端共享同一个优雅截止时间。仅在该期限耗尽且仍有未退出服务时进入强制阶段。已完成的服务不应缩短另一端的预算。

## A3 · Worker 准入与停机

### A3-01 · P1 · 强停后仍可能无限等待

**触发与根因**　执行器暂时忽略取消。旧实现即使等到 WaitDrained 超时，随后仍会裸等 GracefulStop 返回。发出取消通知不能证明执行器已经退出。

**修复**　`40bfeac` 为 Stop、执行名额归零和 GracefulStop 收尾设置共享的强制回收预算。耗尽时报告剩余活动数并返回错误。默认优雅预算 5 秒、强制预算 2 秒，不能据此承诺进程在任意环境下精确于 7 秒内退出。

**回归**　[Worker 停机测试](../cmd/worker/main_test.go) 中的 TestServeDualForcedStopIgnoresCancelBoundedExit 和 TestServeDualForcedStopDelayedCancelReclaimsCleanly 分别覆盖拒绝取消和延迟退出。前者在返回时保留未释放计数，测试清理阶段再放行执行器。

### A3-02 · P1 · Accept 失败后遗漏已有连接

**触发与根因**　先建立连接并发起请求，再让 Listener.Accept 返回永久错误。旧逻辑看到 Serve 已返回就跳过对应服务的清理，已有 Handler 可能继续运行。

**修复与回归**　`40bfeac` 将服务退出结果的读取与连接清理分开。无论哪一端先报错，两端都执行停机流程。TestServeDualUnexpectedAcceptErrorDrainsActiveConnections 检查原始故障、执行退出、名额归零和端口重绑。只在启动时模拟失败覆盖不到已有连接。

### A3-03 · P1 · 非法请求在满载时被误报为过载

**触发与根因**　Mock 请求仅含 system 消息，或最后一条 user 消息缺失 content。旧逻辑在获得名额后才检查文本，空闲时返回 InvalidArgument，满载时先返回 ResourceExhausted。

**修复与回归**　`ec91d18` 在 [Generate](../internal/grpcserver/server.go) 准入前调用可选 RequestValidator。Mock 自行定义文本规则，显式空串仍合法。TestGenerateMockSemanticValidationBeforeAdmission 验证两种负载下的错误码和执行次数。Validate 与 Generate 复用同一提取函数，成功路径仍会调用两次。

**A3 证据范围**　开发方报告修复后 Worker 进程包通过 10 轮竞态测试，gRPC 服务包通过 20 轮，集成测试通过 10 轮。修复前新增测试首先因缺少新接口而编译失败，不能当作旧版运行时故障的复现记录。A3-04 未包含在这些验证中。

## A2 · 协议与生成

### A2-01 · 契约风险 · 缺失字段被当作零值

普通标量 getter 无法区分缺失与显式零值。工具调用的缺失 content 可能变成空串，上游未报告的用量可能被当作实测零值。`3716e0e` 使用 proto3 optional。[二进制往返测试](../tests/proto/inference_test.go) 中的 TestMissingUsagePreservesPresence 和 TestToolCallNullContentRoundTrip 覆盖 RPC 数据保真。HTTP 恢复 JSON null 仍需在转换层验证。

### A2-02 · 工程风险 · 生成物检查漏掉新增文件

只看 git diff 会漏掉未跟踪文件。`8fbdbfb` 在临时目录生成并递归对比整个 gen 目录。A2 隔离验证中，原样检查退出 0，修改、删除和额外新增文件均使 make proto-check 返回非零。首次建协议没有历史 breaking 基线。

## A1 · 配置与测试

### A1-01 · P1 · 空方括号绕过监听地址校验

`:8080` 和 `[]:8080` 经 SplitHostPort 拆分后主机均为空。旧逻辑优先放行空主机，三个地址字段均实测接受非法输入。`c8a2c3f` 中的 [地址校验](../internal/config/validate.go) 先检查方括号是否包裹有效 IPv6，再允许空主机。回归同时保留合法的 `[::1]:8080`。

### A1-02 · P1 · 停机测试可能在排空前就放行请求

调用 cancel 后立即放行 Handler，可能让请求在 Shutdown 开始前完成，测试仍然通过。`9c79e93` 的 [TestServeGracefulDrain](../internal/httpserver/server_test.go) 等待 Listener 实际关闭，确认新连接被拒绝，再放行原请求并验证 HTTP 200。

### A1-03 · P2 · 临时端口重复分配

逐个申请并释放端口时，内核可能再次分配同一端口。`9c79e93` 的 [集成测试](../tests/integration/startup_test.go) 同时持有本轮全部 Listener 后统一释放。释放到子进程重新绑定之间仍有短暂竞争窗口，失败时应保留启动日志。

## 后续维护

新增记录使用稳定编号，如 A4-01。写明严重性、状态、触发条件、预期与实际行为、根因、修复及回归用例。区分静态推断、编译失败、实际复现和修复后实测。修复后将原条目移入对应阶段，保留编号并补充提交号与证据。没有新问题时无需追加。禁止记录凭据、完整请求或工具输出。
