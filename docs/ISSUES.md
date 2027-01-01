# InferGate 开发问题记录

按任务编号检索。优先记录会改变请求结果、影响资源回收或造成测试误判的问题。行为以 [SPEC](SPEC.md) 为准，进度见 [ROADMAP](ROADMAP.md)。历史记录中的提交号指向引入防护或修复的版本。历史验证记录中的 `$VERIFY_ROOT` 表示仓库外独立证据根目录（例如 `$HOME/verification-data/InferGate`），原始证据未随 Git 仓库提交，实际路径已参数化。

## 待处理

- R1-05（P2）：Gateway 根 Span 仍在请求解析与入口拒绝之后创建，HTTP 入口阶段覆盖不足；本轮确认契约缺口但涉及中间件/根 Trace 结构调整，未扩大实现范围，详见下方 R1 记录。

## R2 · 发布整理

### R2-C1 · P1 · Gateway 缺少 SPEC 约定的 GET /readyz 与 Kubernetes readinessProbe

**状态**　已通过失败测试复现并修复；定向单元、竞态与真实进程测试通过，真实 Kind 探针切换与 Pod 停止接流留待 R3 部署验收。

**触发与复现**　[SPEC](SPEC.md) 第 2 节要求 Gateway 公开 `GET /readyz` 表示配置加载完毕、调度器已启动且未进入排空，且单池忙或暂时无后端不摘除网关。原实现公开 Router 仅注册 `/healthz`，新增 [readiness_test.go](../internal/gateway/readiness_test.go) 在实现前运行 `mise exec -- go test ./internal/gateway -run '^TestRouterReadyz' -count=1`，5 个用例均因 `/readyz` 返回 404 失败；部署清单 `30-gateway.yaml` 的 Gateway readinessProbe 也仍使用 `/healthz`。

**根因与修复**　Gateway 未暴露 Scheduler 的唯一权威关闭状态，公开路由也未注册 `/readyz`。修复提交 `4af9c7a` 在 [scheduler.go](../internal/scheduler/scheduler.go) 增加轻量只读查询 `Scheduler.Ready()`，与 `Submit`/`Close` 共享 `capMu`，仅读取 `closed` 标志；不检查 Worker 健康、实例可用性、池容量或队列，也不执行 I/O。[router.go](../internal/gateway/router.go) 在业务组之外注册 `GET /readyz`：就绪返回 200 `{"status":"ready"}`，调度器关闭/排空时返回 503 `{"status":"not_ready"}`；不要求 Bearer、不占 HandlerLimiter、不入队或取 Lease、不调用 Worker/远程 API、不进入推理指标，并沿用 `X-Request-ID` 与 `SafeRecovery`。Gateway Deployment 的 readinessProbe 改为 `/readyz`，liveness 保持 `/healthz`。

**回归与证据**　[readiness_test.go](../internal/gateway/readiness_test.go) 覆盖正常就绪、无可用 Worker 与池容量耗尽仍就绪、入口鉴权/限流隔离、不产生推理指标、关闭后保持 503、`/healthz` 保持 200 及关闭并发无竞态；[scheduler/readiness_test.go](../internal/scheduler/readiness_test.go) 验证 `Ready()` 随 `Close()` 不可逆变为 false。`mise exec -- go test -race -count=3 ./internal/gateway -run '^TestRouterReadyz'` 与 scheduler 定向竞态测试通过；[startup_test.go](../tests/integration/startup_test.go) 通过真实 Gateway 进程 TCP 验证 `/readyz` 已装配，并验证 Worker 退出后 Gateway 仍保持就绪。Gateway 停机时监听可能先关闭，不人为延长排空或保证外部观察到 503 窗口。Worker `/readyz` 行为保持原样。

### R2-C3b-01 · P1 · Docker 构建上下文未排除本地秘密与本地构建产物

**状态**　已通过隔离 `FROM scratch` 构建上下文检查与 `docker compose config --quiet` 验证并修复（`7dfb4bf`）。

**触发与影响**　原 `.dockerignore` 只列出少量固定目录/扩展名，未同步 `.gitignore` 中的 `.env.*`、`/kubeconfig`、`*.p12`/`*.pfx`、根目录 `gateway`/`worker`、`*.test`/`*.prof`、覆盖率文件与原始实验数据等忽略规则。以 `context: .` 执行 `docker compose up --build` 时会把这些本地文件送入 Docker daemon/BuildKit 上下文；虽然当前 `Dockerfile` 只显式 `COPY` 源码目录，不会直接复制到最终镜像，但存在秘密泄露面与上下文膨胀风险。

**修复与回归**　`7dfb4bf` 将 `.dockerignore` 改为默认排除全部内容、仅放行 `go.mod`、`go.sum`、`api/`、`gen/`、`cmd/`、`internal/` 的构建输入白名单，并在允许目录内继续排除 `.env*`、`kubeconfig`、证书/密钥容器、测试/性能分析产物、覆盖率文件和 `bin/`；不修改用户 `.gitignore`、不改成 `COPY .`、不使用全局 `*.json/*.yaml/*.csv/*.md` 忽略规则。使用仅含合成哨兵文件的隔离 `git archive HEAD` 上下文执行 `FROM scratch` 的 `COPY . /out` 验证：102 个必要构建文件进入上下文，根目录 `gateway`/`worker`、`.git`、`.env*`、kubeconfig、证书/密钥、`bin/`、`study-export/`、个人压缩包、原始实验数据和各类测试产物均未进入；`docker compose config --quiet` 通过。该检查验证构建上下文，不替代基础镜像拉取后的完整镜像构建。

### R2-C3b-02 · P1 · E1 实验输出可能覆盖既有原始数据与分析结果

**状态**　已实际复现并修复（`2ec80cb`）；`mise exec -- go test ./tools/e1load` 与定向 `-race -count=3` 通过。

**触发与影响**　`tools/e1load` 原先通过 `os.Create`/`os.WriteFile` 写 `requests.jsonl`、`unsent.jsonl`、`samples.jsonl`、`summary.json` 与离线分析 `analysis.json`。重复使用同一 `-out-dir` 会截断已有原始实验数据或分析结果；并发运行同一目录还可能互相覆盖/混合出不完整结果。旧测试复现时，已有文件被覆盖且 `executeRun` 在目标已存在时仍发出实际推理请求。

**修复与回归**　`2ec80cb` 在发出正式负载前一次性检查并认领全部四个负载输出目标：先 `Lstat` 全部目标以便在发现如仅 `summary.json` 冲突时提前拒绝且不创建其它文件，再以 `O_CREATE|O_EXCL` 创建并持有句柄，失败时只关闭/删除本次自己的部分创建；离线分析在写入前检查并以 `O_EXCL` 创建 `analysis.json`。已有文件与无关文件绝不截断或删除；写入/关闭错误返回非零且不会打印成功路径；未增加 `--force`，未改实验统计或文件名。回归见 [e1load_test.go](../tools/e1load/e1load_test.go)（已有各输出文件拒绝且不发请求、无关文件保持、空目录正常输出、并发仅一个运行成功、部分创建清理）与 [analyze_test.go](../tools/e1load/analyze_test.go)（已有 `analysis.json` 拒绝、空目录正常写入）。

### R2-C3b-03 · P1 · Kind 集群查询失败被误判为集群不存在并继续创建/清理

**状态**　已通过隔离模拟 CLI 复现并修复（`9c96850`）；GPT 复审发现目标集群不存在时仍可能继续清理本地资源的边界，已完成最小修复并补充回归；`mise exec -- go test ./deploy/kind -count=1` 与逐文件 `bash -n` 通过。

**触发与影响**　原 `deploy/kind/up.sh` 与 `down.sh` 使用 `kind get clusters 2>/dev/null | grep -Fxq "${KIND_CLUSTER_NAME}"`：`kind get clusters` 自身失败（输出为空且管道退出码由 `grep` 决定）被当成“查询成功但目标集群不存在”。`up.sh` 因此可能继续构建镜像并尝试创建集群；`down.sh` 可能继续删除专用 kubeconfig 与本地项目镜像。另 `down.sh` 未先检查 `kubectl` 存在性，命令缺失会被误报为“context not found”。

**修复与回归**　`9c96850` 改为显式取得 `clusters="$(kind get clusters)"` 并检查命令退出状态；失败时输出准确诊断、非零退出，且在 `up.sh`/`down.sh` 中均不执行构建、创建、删除集群、删除 kubeconfig 或删除镜像。`down.sh` 仅在目标集群存在分支使用 `kubectl`，调用前检查命令存在性；保留专用 kubeconfig/context 校验、命名空间归属保护与既有清理范围；`monitoring-up.sh` 的 HPA 提示同步改为普通部署/F2/F3 中性说明。回归见 [deploy/kind/scripts_test.go](../deploy/kind/scripts_test.go)：使用独立临时 `HOME`、`PATH` 与模拟 `kind`/`kubectl`/`docker` 覆盖查询失败、成功但为空/仅其它集群、项目集群已存在、缺少专用 kubeconfig、context 不匹配、缺少 `kubectl` 以及仅清理项目资源，不连接真实集群或镜像。

**复审补充（目标集群不存在边界）**　`kind get clusters` 成功但结果为空或仅有其它非项目集群时，原 `down.sh` 虽然输出 `nothing to delete`，仍继续执行专用 kubeconfig 与本地项目镜像删除逻辑。修复在不存在分支输出提示后立即 `exit 0`：脚本幂等成功退出，不调用 `kind delete`、`kubectl` 或 `docker image rm`，已有专用 kubeconfig 与本地同名镜像保持不变；`kind delete cluster` 失败时仍由 `set -e` 提前退出，不继续删除 kubeconfig 或镜像。`TestDownCleansOnlyProjectResources` 补充空集群列表、仅其它集群（均设置 `dockerInspect="0"` 与 kubeconfig 哨兵）及 `kind delete` 失败保留行为的断言。

## R1 · 工程正确性收尾

### R1-01 · P1 · OTel SampleRatio 接受 NaN 违反 [0,1] 配置契约

**状态**　已实际复现并修复（`798c367`）。

**触发与复现**　在 [observability_test.go](../internal/config/observability_test.go) 的现有表驱动用例补充 `NaN` 并运行 `mise exec -- go test ./internal/config -run 'TestLoadGatewayAdminAndOTelValidation/OTel_采样比例NaN|TestOTelSampleRatioBoundariesForGatewayAndWorker/reject_NaN'`：修复前 `NaN` 被 `strconv.ParseFloat` 解析后绕过 `ratio < 0 || ratio > 1` 比较，`LoadGateway` 返回 `nil` 错误。

**根因与修复**　[observability.go](../internal/config/observability.go) 的区间判断无法命中 NaN。`798c367` 增加 `math.IsNaN(ratio)` 拒绝条件，保持错误格式、默认值与其他校验不变；`TestOTelSampleRatioBoundariesForGatewayAndWorker` 覆盖 `0`/`0.5`/`1` 与 `-0.1`/`1.5`/`NaN`/`+Inf`/`-Inf`，并同时验证 Gateway 与 Worker 共用的 `loadOTelConfig` 路径。

### R1-02 · P1 · Gateway Tracing 初始化晚于 ClientConn 创建且失败路径未回收资源

**状态**　已静态确认真实顺序缺陷并通过定向测试修复（`4aa5cfc`）；后续按 OTel 实际行为修正了问题描述（不改变初始化顺序与回收实现）。

**触发与影响**　`otelgrpc`（版本见 [go.mod](../go.mod)）的 `NewClientHandler` 在构造时读取 `otel.GetTracerProvider()` 与传播器；[main.go](../cmd/gateway/main.go) 原在 `runWithDeps` 中先执行 `registry.Reconcile` 创建静态 Worker `ClientConn`，后在 `serveGateway` 才调用 `InitTracing`，使 StatsHandler 的构造早于本轮 Tracing 配置；同时原 `InitTracing` 失败发生在 HTTP/admin/pprof Listener 已绑定之后且未关闭它们。核查 OTel Go v1.48 源码可知默认全局 `TracerProvider` 为委托式实现，首次 `SetTracerProvider` 会把先创建的 Tracer 委托到新 Provider，因此不能断言旧实现必然“永久绑定 noop”或必然丢失客户端 Span；顺序调整的目的是确保 StatsHandler 构造时即取得本轮配置的 Provider，并消除初始化失败时的 Listener 遗留。`InitTracing` 对配置校验通过的 `host:port` 使用 lazy `grpc.NewClient`，常规启动不能稳定触发失败，因此通过装配层 `initTracing` 测试缝验证失败与关闭路径。

**修复与回归**　将 `InitTracing` 移至 `runWithDeps` 最前（早于 ClientConn、探测/发现与 Listener），以 defer 逆序保证正常停机在 HTTP 排空、Worker ClientConn 与调度器关闭之后再有界关闭 TracerProvider；删除 `serveGateway` 内重复初始化。新增测试覆盖：初始化失败时未创建客户端、未启动发现、未绑定 Listener；Tracing 早于客户端创建；后续 client/pprof Listener 绑定失败时已建 Listener、ClientConn 与 Tracing 均恰好回收一次；正常排空后 Tracing 在 Listener 与 ClientConn 关闭之后关闭。相关用例 `-race -count=3` 通过。

### R1-03 · P1 · Gateway 请求根 Span 失败终态不完整且远程 HTTP 调用缺少上游 Span

**状态**　已通过失败测试复现并修复（`4c83721`）。

**触发与复现**　新增 [tracing_r1_test.go](../internal/gateway/tracing_r1_test.go) 使用 OTel `SpanRecorder` 覆盖 Unary/SSE：修复前正常 Unary、调度拒绝、实例查找失败、本地/远程后端失败、响应转换失败与请求超时均只有根 Span 基础属性，`outcome`/`error_code` 为空且状态未标记 Error；远程 Unary/SSE 无独立上游 Span。核实 `trace.SpanFromContext(rpcCtx)` 实际返回根 Span（`rpcCtx` 由 `traceCtx` 派生），SSE 既有 `settleOutcome` 已维持唯一结算路径。

**修复与回归**　仅在非流式路径使用受控枚举 `outcome`/`error_code` 与 Error Status（504 归类 `expired`），客户端取消记录 `cancelled` 与系统故障区分；流式继续由 `serveStreamCompletion` 的 `settleOutcome` 唯一结算根 Span。远程 Unary 增加 `gateway.remote.generate`，远程 SSE 增加 `gateway.remote.stream` 且覆盖建连、响应头等待、全部 `Recv` 与关闭生命周期，不在收到响应头后提前结束。Span 只写既有池别名、操作、实例 ID、有限 outcome/error_code 与首内容事件，不写原始错误正文、API Key、提示词或模型输出；回归测试用敏感标记覆盖全部路径。相关用例 `-race -count=3` 通过。远程上游 Span 与下游交付终态的进一步分离见 R1-06。

### R1-06 · P1 · 远程上游 Span 耗时与终态错误绑定下游交付

**状态**　已通过失败测试复现并修复（`f68ef02`）。

**触发与复现**　[router.go](../internal/gateway/router.go) 原对 `gateway.remote.generate` 使用 `defer remoteSpan.End()`，响应转换、JSON 编码与下游写入均计入上游 Span；[stream.go](../internal/gateway/stream.go) 原让 `gateway.remote.stream` 复用 `settleOutcome` 的下游交付终态，上游合法 final + EOF 后若 `[DONE]` 写入失败会把上游 Span 记为 `failed`，上游建流/Recv 错误也缺少 `error_code`。失败测试见 [tracing_r1_test.go](../internal/gateway/tracing_r1_test.go) `TestGatewayTracingRemoteUpstreamSpanLifecycle`：修复前分别报远程 Span 未在阻塞写前结束、`gateway.remote.stream outcome = failed, want completed`、上游错误 `error_code` 为空。

**修复与回归**　远程 Unary 在调用返回并确定结果后立即结束上游 Span，再执行响应转换与写出；远程 SSE 增加独立 `finishUpstream`/`finishUpstreamAPIError` 生命周期，仅在上游建流、`Recv`、final + EOF 或协议错误边界结算，并保留 defer 兜底仅用于异常提前退出。合法 final + 正常 EOF 立即确认上游 `completed`，其后下游写入失败只影响根 Span；上游未完成时的客户端取消或下游写入失败记为 `cancelled`（预算耗尽为 `expired`），不误判为上游故障。Gateway 根 Span 仍仅由 `settleOutcome` 结算，Lease 释放、RPC context/deadline 与业务成功条件不变。新增测试覆盖阻塞下游写时上游 Span 已结束、DONE 写失败、远程建流/Recv 错误、下游提前失败与客户端取消。

### R1-07 · P1 · 追踪测试阻塞点异常退出时泄漏 Handler goroutine 与 Lease

**状态**　已确认测试缺陷并修复（`18693e5`）。

**触发与复现**　[tracing_r1_test.go](../internal/gateway/tracing_r1_test.go) 原远程 SSE 生命周期测试在 `scriptedChunkStream` hook 中永久阻塞 `<-release`，若主测试在释放前 `t.Fatal`，Handler goroutine 不会退出并继续持有 Scheduler Lease；Unary/SSE 客户端取消测试也缺少异常路径的 Context 取消与 goroutine 等待。请求截止时间测试原使用 `30ms` 真实计时，慢调度或 `-race` 下可能在到达 Worker 前提前超时。

**修复与回归**　阻塞 hook 同时响应显式放行与请求 Context 取消，并使用 `sync.Once` 防止重复 close；取消/阻塞用例注册 `t.Cleanup` 取消 Context、放行阻塞点并等待 Handler 有界退出，Cleanup 注册晚于 OTel Recorder 恢复，保证请求退出后才恢复全局 `TracerProvider`；`ctxBlockingStream` 使用 `sync.Once` 关闭进入信号。请求截止时间改用同步确认进入 Worker 后触发的手动 deadline 上下文，不再依赖短计时。相关用例 `-race -count=3` 通过。

### R1-05 · P2 · Gateway 根 Span 仍在请求解析之后创建（保留风险）

**状态**　静态审查与现有测试结构确认；本轮按范围记录，未修改中间件与根 Trace 结构。

**触发与影响**　`gateway.chat_completions` 根 Span 在 `DecodeAndParseRequestWithPools`、早期超时检查、鉴权与入口限流之后创建。因此 401/429/400/404/413/读体超时/客户端读体取消等早期返回不产生根 Span；成功请求的根 Span 起始时间也晚于 HTTP 入口，未完整满足 SPEC 第 5 节“OTel 从 HTTP 入口覆盖调度等待、上游请求、首内容事件及结束”。

**最小修复方向与成本**　需在既有 `requestIDAndEntryDeadlineMiddleware` 或新增局部入口阶段启动根 Span，将 Trace Context 写入请求上下文，并统一在请求结束时按现有有限错误码/outcome 结算早期拒绝与取消；同时保留 `/healthz`、404/405 与健康探测过滤。该改动会调整全局根 Span 生命周期和所有早期返回的终态归属，属于中间件/根 Trace 结构调整，后续独立任务评估。

## F2 · Kubernetes 自定义指标与 HPA

### F2-01 · P2 · 监控卸载时 Prometheus CR finalizer 残留导致 Helm 卸载超时

**状态**　已实际复现并修复（`c3def50`）；第一轮审查（`1efe3e2`）移除自动清空 finalizer 分支并补充失败处理；已通过 GPT 第二轮复审关闭。

**触发与复现**　首次执行 [deploy/kind/monitoring-down.sh](../deploy/kind/monitoring-down.sh) 时，`helm uninstall infergate-monitoring --wait --timeout 5m` 返回 `uninstallation completed with 1 error(s): context deadline exceeded`；`monitoring` namespace、Prometheus CR、StatefulSet 与 Prometheus Pod 均保留。残留 Prometheus CR 已带 `deletionTimestamp`，finalizer 为 `monitoring.coreos.com/status-cleanup`，而 Operator Deployment 已不存在。记录见证据 `cleanup/monitoring-down.txt`、`cleanup/leftovers-after-timeout.txt`、`cleanup/stuck-prometheus-cr.yaml`。

**根因与修复**　kube-prometheus-stack 卸载会同时删除 Operator 与 Prometheus CR；CR 的 finalizer 由 Operator 移除。Operator 先退出后 finalizer 无法清理，Helm `--wait` 超时并阻断后续 namespace 删除。`c3def50` 将 `monitoring-down.sh` 改为先删除 Prometheus CR 并等待其消失，再卸载 KPS；若重跑时 Operator 已缺失，先清空该 CR 的 finalizer 再删除，同时增加失败诊断 trap。第一轮审查（`1efe3e2`）删除了该自动清空分支：Operator 缺失/查询异常或 CR 删除超时时输出诊断并保留现场，恢复 Operator 后重跑；详见 F2-04。cluster-scoped CRD 仍按既有约定保留，由 `deploy/kind/down.sh` 删除整个专用集群时清理。

**验证**　对首次失败后的残留状态重跑修复脚本成功（清除 finalizer、删除 CR、卸载 release、删除 namespace，约 7 秒）；重新执行 `monitoring-up.sh` 后再走正常卸载顺序也成功。第一轮修复的新失败路径与正常流程复测见 `F2-review-fixes/cleanup/`、`retry/` 与 [docs/verification/F2.md](verification/F2.md) 4.3、4.5。证据：`cleanup/monitoring-down-retry.txt`、`cleanup/monitoring-down-normal.txt`、`cleanup/monitoring-up-for-cleanup-test.txt`；完整验收见 [docs/verification/F2.md](verification/F2.md) 4.3。

### F2-02 · 观察项 · HPA 通过 discovery 选择 `custom.metrics.k8s.io` 版本

**状态**　已在真实 kind 实测确认；仅涉及部署配置（`97e8b5c`），未修改生产代码或依赖；已通过 GPT 第二轮复审确认，保留为观察项。

**触发与验证**　官方 prometheus-adapter Chart `5.5.0` 只创建 `v1beta1.custom.metrics.k8s.io`；F2 values 通过 Chart 支持的 `extraManifests` 额外创建 `v1beta2.custom.metrics.k8s.io`（后端仍为同一官方 adapter Service）。两个 APIService 均 Available，`/apis/custom.metrics.k8s.io` 的首选版本为 v1beta2，逐 Pod raw 查询正常。主验收后临时删除 v1beta2 APIService：API group 只剩 v1beta1，v1beta2 raw 查询返回 NotFound；此时创建临时 HPA 并等待 40 秒，状态仍为 `ScalingActive=True` 且 `currentMetrics` 存在（值 0），说明 Kubernetes 1.37 HPA 客户端按 discovery 选择 v1beta1 仍可工作。随后删除临时 HPA 并重跑 `monitoring-up.sh`，两个 APIService 恢复 Available。

**结论**　补充 v1beta2 让 HPA 使用 `custom.metrics.k8s.io` 的首选版本；这不是修复 v1beta1-only 时必然失败的故障。若未来要缩小集群 API 面，可移除该 extraManifest，但必须重新验证 HPA 与逐 Pod 查询。证据：`hpa/v1beta2-gap/*`、`deploy/custom-metrics-api-group.json`、`deploy/custom-metrics-v1beta2-resources.json`、`deploy/t01-readiness.txt`。

### F2-03 · 已知限制 · namespace 映射不聚合，已删除 Pod 的自定义指标短时仍可能返回

**状态**　已在真实 kind 观测并记录；不修改产品代码；已通过 GPT 第二轮复审确认，保留为已知限制；F3 使用逐 Pod 指标时需遵守该口径。

**表现与边界**　Adapter 规则同时把 `namespace`、`pod` 映射到 Kubernetes 资源，但 `metricsQuery` 不做聚合。多 Pod 时 namespace 级自定义指标查询返回单个 namespace 对象值，未做跨 Pod 求和；HPA 只使用 `Pods` 资源，不使用 namespace 级值。删除 Pod 后，Prometheus 的 TSDB series index 仍保留旧序列元数据，逐 Pod 自定义指标路径在 Prometheus 序列失效前仍可能返回旧值（本次删除后约 8.2 秒报错）；Prometheus 即时查询约 7.8 秒内停止返回旧序列，Adapter 的 `pods/*` 列表约 1.6 秒内移除旧 Pod。HPA 的 `currentMetrics` 只包含当前 Pod 集合。

**证据**　`metrics/namespace-level-probe.txt`、`metrics/t05-observe.jsonl`、`metrics/t05-analysis.json`、`metrics/t04-analysis.json`；完整结果见 [docs/verification/F2.md](verification/F2.md) 5.4、5.5 与第 6 节。

### F2-04 · P1 · 安装可能接管已有 monitoring namespace，卸载据此误删非项目资源

**状态**　第一轮审查静态确认原脚本行为；修复（`1efe3e2`）后已在独立 kind 验证保护行为；已通过 GPT 第二轮复审关闭。

**触发与预期**　原 [monitoring-up.sh](../deploy/kind/monitoring-up.sh) 对已存在的 `monitoring` namespace 直接 `kubectl apply`，会把 `infergate.io/monitoring=f2` 加入标签；[monitoring-down.sh](../deploy/kind/monitoring-down.sh) 仅在最后按该标签决定是否删除 namespace。因此一个原本属于用户的同名 namespace 可能被加上项目标签，随后在卸载时被删除。此外卸载在 Operator 已缺失时会自动清空 Prometheus CR 的全部 finalizers，绕过该 CR 的清理保护。

**修复**　`1efe3e2`：安装前区分 namespace 不存在、F2 所有、非 F2 所有和 API 查询异常：仅对不存在者 `create`，已带 F2 标签时复用，非 F2 或查询异常时输出错误并非零退出；卸载在任何删除前验证 namespace 归属，异常或非 F2 时拒绝，卸载结束时再次验证归属后才删除 namespace，namespace 不存在时安全退出 0；移除自动清空 Prometheus CR finalizers 的逻辑，保留先删 CR 再卸载 Operator 的正常顺序；Operator 缺失、Operator 查询异常、CR 删除超时均输出诊断并非零退出，保留 CR finalizer 与 namespace，恢复 Operator 后可重跑。

**验证**　独立 kind v1.37.0 中：已有非项目 `monitoring` namespace（含 sentinel ConfigMap）时安装与卸载均退出 1，标签、sentinel、namespace 保持原样；namespace 归属查询异常注入时安装/卸载均退出 1 且未删除任何资源；Operator 缺失和 Operator 查询异常时退出 1 且 CR 无 `deletionTimestamp`、finalizer 保留；Operator 缩至 0 副本时 CR 删除 180s 超时（实测 181s）退出 1 并输出 finalizer/时间戳；恢复 Operator 后正常卸载退出 0。正常路径 CR 存在且 Operator 就绪时先删 CR 再卸载 KPS，退出 0。证据：`$VERIFY_ROOT/F2-review-fixes/namespace/`、`retry/`、`cleanup/`；详见 [docs/verification/F2.md](verification/F2.md) 4.3、4.5。

### F2-05 · P2 · 监控就绪判定可能被其他 infergate 抓取目标与 APIService 状态提前满足

**状态**　第一轮审查静态确认原脚本行为；修复（`1efe3e2`）后已在独立 kind 验证就绪判定；已通过 GPT 第二轮复审关闭。

**触发与预期**　原 `monitoring-up.sh` 使用 `count(up{namespace="infergate"} == 1)` 等待抓取就绪，任何其他 infergate namespace 抓取目标（例如后续 Gateway）都能满足；两个 APIService Available 后也没有验证 Adapter 是否真的对当前 ready Worker 返回 `mock_worker_active_requests`，指标尚未可用时脚本可能报告就绪。

**修复**　`1efe3e2`：Prometheus 等待查询改为 `count(mock_worker_active_requests{namespace="infergate",job="mock-llm-worker",service="mock-llm-worker"})`；APIService Available 后以 3s 间隔有界轮询 Custom Metrics API（总超时 180s），只从 EndpointSlice `conditions.ready=true` 的当前 Worker 选择 Pod，并按 Pod 查询 v1beta1/v1beta2；两个版本都返回该指标才完成，值为 0 是合法读数；不使用固定长 sleep，不引入新工具依赖。

**验证**　从零安装耗时 197s 退出 0；当前就绪 Worker 的原始 `/metrics` 为 `mock_worker_active_requests 0`，Prometheus 查询 `count(...)` 返回 1，Custom Metrics API v1beta1 与 v1beta2 的 `MetricValueList` 均包含该 Pod 且 `value="0"`；唯一活跃抓取目标为 Worker 9091。证据：`$VERIFY_ROOT/F2-review-fixes/readiness/` 与 `cleanup/monitoring-up-clean-cycle.txt`；详见 [docs/verification/F2.md](verification/F2.md) 4.1、4.5。

## F1 · 动态 Worker 实例生命周期

### F1-01 · P1 · 新增连接失败阻止已移除旧实例停派

**状态**　已实际复现、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`9c84373`）。

**触发与复现**　原 [Reconcile](../internal/workerregistry/registry.go) 先批量创建新连接，再处理旧实例退休。定向测试 `TestRegistryClientCreationFailureStillRetiresRemovedInstance` 在健康 A、B 均已持有 Lease 时协调 B、C 且 C 的 ClientFactory 返回错误：修复前 A 仍为 `Available=true` 并继续可派发；`TestRegistrySameUIDAddressChangeFailureStillStopsOldInstance` 同样复现同 UID 换地址时旧实例未停派。

**根因与修复**　`9c84373` 将 Reconcile 拆为两阶段：先在 Registry 临界区应用已确认的删除/换地址停派、失效 pending 清理与容量变更，再在锁外批量创建新连接；任一创建失败只关闭本批新建客户端，不回滚已确认的停派。未变化实例不触碰；旧 Lease 仍可 Resolve 并完成，最后释放后旧连接仅关闭一次；调度器/Prober 已停机错误统一归类为 `ErrStopped`。

### F1-02 · P1 · Registry.Close 依赖退休协程无界等待

**状态**　已实际复现、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`c111fa1`）。

**触发与复现**　原 `Close` 直接 `cleanupWG.Wait()`，退休协程又无界等待 `<-probeDone` 与 `<-drain`。修复前用 200ms 超时的探测测试复现：持有 Lease 调用 `Close()` 超过 200ms 仍不返回，释放 Lease 后才完成；最终回归 `TestRegistryCloseTimesOutWithHeldLeaseAndReclaimsSafely` 验证同场景在预算内返回 `ErrCloseTimeout`、执行强制回收且 pending 不激活。

**根因与修复**　`c111fa1` 将 `Close` 改为 `Close(ctx)`，增加仅在 Close 预算耗尽时关闭的 `forceCh`，解除退休协程对 probe/drain 的等待；强制回收后仍等待清理协程完成最终关闭，不遗留永久阻塞协程。Gateway 增加 `workerRegistryCloseTimeout`（2s）并将 Close 错误通过 `runWithDeps` 返回；新增 `TestRunWithDepsBoundedRegistryCloseWhenLeaseOutlivesHTTPForce` 覆盖 HTTP 强停后仍持有 Lease 的 Handler。正常动态摘除仍严格等待最后 Lease；强停后的延迟 Release 不下溢、不重复关闭、不激活 pending。预算边界：ctx/forceCh 只覆盖对 probeDone 与 Lease drain 的等待，不中断 `Prober.Stop` 与底层 `Client.Close`，二者仍须自身及时返回，因此不宣称所有底层操作都在 2 秒内完成。

### F1-03 · P2 · Gateway 重复初始化 OpenTelemetry TracerProvider

**状态**　已静态确认、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`807ee27`）。

**触发与复现**　源码检查 [cmd/gateway/main.go](../cmd/gateway/main.go) 可见 `runWithDeps` 与 `serveGateway` 各调用一次 `observability.InitTracing`，启动过程中会创建第二个 TracerProvider 并覆盖全局 provider，前一个的 Shutdown/Exporter 失去所有者。未构造 provider 计数测试；静态确认启动路径中两处均存在且无测试直接调用 `serveGateway`。修复后 `grep -n InitTracing cmd/gateway/main.go` 仅剩进程级一处。

**根因与修复**　`807ee27` 删除 `serveGateway` 内的重复初始化与 defer shutdown，只保留 `runWithDeps` 中位于 scheduler、workerregistry 与 Worker gRPC ClientConn 创建之前的唯一初始化，并在 HTTP 排空后使用原有独立有界超时关闭。定向测试 `go test ./cmd/gateway ./internal/workerregistry` 通过。

### F1-04 · P2 · Docker 构建器 Go 版本与 go.mod 不一致

**状态**　已静态确认、修复并实际完成镜像构建与 kind 部署，已通过 GPT 最终源码复审关闭（`3a594d8`）。

**触发与复现**　[Dockerfile](../Dockerfile) builder 原为 `golang:1.26-bookworm`，而 `go.mod`/`mise.toml` 要求 Go `1.27.5`；构建依赖 `ENV GOTOOLCHAIN=auto` 额外下载工具链，增加网络与可重复性风险。F1 kind 验收构建镜像前静态确认。

**根因与修复**　`3a594d8` 将 builder 固定为 `golang:1.27.5-bookworm`，与本地/CI 工具链一致；随后 `./deploy/kind/up.sh` 实际构建 `infergate:kind-f1-v1`、部署并完成全部 kind 实验。

### F1-05 · P1 · EndpointSlice 聚合丢失 terminating/未就绪冲突与重复 IP:port 容量风险

**状态**　已实际复现、修复并经定向测试与独立 kind 复测验证，已通过 GPT 最终源码复审关闭（`1f62d80`）。

**触发与复现**　原 [aggregate.go](../internal/k8sdiscovery/aggregate.go) 先调用 `endpointReady` 再按 UID 去重。失败测试 `TestCollectInstancesNonDispatchableUIDStateWinsRegardlessOfOrder` 构造同一 Pod UID 的 ready 切片与 terminating、Ready=false、Ready=nil、Serving=false 切片（两种遍历顺序）：修复前仍返回 `uid-a` 可派发实例；`TestCollectInstancesMalformedEndpointOrPortBlocksSameUID` 与 `TestCollectInstancesRejectsDuplicateAddressAcrossDifferentUIDs` 同样复现异常端口/地址被忽略、两个不同 UID 共享 IP:port 时返回两个实例（会被 Registry 按实例重复核算容量）。

**根因与修复**　`1f62d80` 改为先按 UID 汇总后再决定候选：同一 UID 的任意 terminating/未就绪/Serving false/异常地址端口状态优先阻断，后续切片中的 ready 条目不能恢复；不同未阻断 UID 共享同一 IP:port 时全部阻断；旧 terminating UID 的地址不参与跨 UID 判断，保留 IP 复用恢复；其他 Service/Namespace 与 IPv6/FQDN 数据不参与目标聚合；结果与顺序无关、冲突移除后恢复。新增 `TestCollectInstances...` 系列覆盖冲突优先级、异常端口/地址、重复地址容量、隔离与恢复。独立 kind 复测 96/96 请求完整终态通过（见 [F1.md](verification/F1.md) 5.10）。

### F1-06 · P1 · Worker `/drain` 非本地可触发不可逆排空

**状态**　已实际复现、修复并经定向测试与独立 kind 复测验证，已通过 GPT 最终源码复审关闭（`22e2b23`）。

**触发与复现**　原 `GET /drain` 无条件调用 `BeginDrain` 与 Health Shutdown，未检查请求来源；管理端口绑定 `0.0.0.0:9091`。失败测试 `TestWorkerDrainRequiresLoopbackRemoteAddr` 以非回环 `RemoteAddr`（含伪造 `X-Forwarded-For: 127.0.0.1`）请求：修复前返回 200 并进入 draining。

**根因与修复**　`22e2b23` 在 handler 中仅依据 TCP `RemoteAddr` 判断回环，普通非本地请求返回 403，不读取可信代理头；新增同一 worker 二进制的 `worker drain` 子命令，默认连接 `127.0.0.1:<admin port>/drain`、客户端超时有界（2s）、目标必须回环；Kubernetes preStop 从 `httpGet` 改为 `exec ["/usr/local/bin/worker", "drain"]`。未新增独立管理服务、权限框架或运行时工具，Dockerfile 未变；readiness、metrics、SIGTERM 排空路径保持。kind 实测：另一 Pod 经 Worker IP 伪造 XFF 得 403 且 readiness 仍 200；Pod 内 `worker drain` 返回 0、readiness 变 false/503、EndpointSlice ready=false，二次执行仍为 0。

### F1-07 · P2 · discovery 同步失败原因被主动 cancel 覆盖

**状态**　已实际复现、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`c61011b`）。

**触发与复现**　原 [discovery.go](../internal/k8sdiscovery/discovery.go) `Start` 在同步失败后先调用 `cancel()` 再读取 `runCtx.Err()`；失败测试模拟 List 持续失败触发同步超时，修复前错误为 `wait for EndpointSlice cache sync: context canceled`，把本地同步超时误归因为父 Context 取消。

**根因与修复**　`c61011b` 在清理前保存 `parentErr` 与 `syncErr`：父 Context 结束返回 `context.Canceled` 归因，本地超时返回 `timed out after ...: context.DeadlineExceeded`；`TestDiscovererStartSyncFailuresAreBoundedAndCleaned` 分别断言父 Context 取消与同步超时两种错误。

### F1-08 · P2 · 旧 F1 Stream 证据被截断，HTTP 200 不能当作流式成功

**状态**　已只读核对原始记录并更正文档、完成独立 kind 终态复测，已通过 GPT 最终源码复审关闭（新复测 `F1-review-fixes`；代码提交 `1f62d80`/`c61011b`/`22e2b23`）。

**触发与复现**　只读审计旧 `$VERIFY_ROOT/F1/requests/drain421.jsonl`：48 条 Stream 均 HTTP 200 且 `done=true`（旧 harness 采集时观测到 `[DONE]`），但每条 `response_sample` 恰为 1024 字符并截断，无法回读 `finish_reason` 或确认无 SSE error；52 条 Unary 的 `response_sample` 完整（241 字符）且含 `finish_reason=stop`。

**根因与修复**　旧 harness 将响应样本截断保存，文档仅据此写成 HTTP 200/全部请求成功，未区分流式终态。已在 [F1.md](verification/F1.md) 5.4/7 明确该证据边界；独立新目录 `F1-review-fixes` 的 4→2 缩容复测逐请求保存完整 SSE body，并由独立校验器确认 48/48 Stream 均有唯一末位 `[DONE]`、紧邻的 `finish_reason=stop`、0 SSE error、正常 EOF，旧记录保持未改且校验通过。

### F1-09 · P1 · 动态移除实例与池定时器截止时间读取发生数据竞争

**状态**　已由 GitHub Actions CI 实际捕获、修复并经定向竞态与完整 `make check` 验证，待 GPT 复审（`1a84d70`）。

**触发与复现**　CI Run `52788939028`（`ff9d994`）在 `TestRegistryConcurrentReconcileAcquireReleaseAndStop` 报数据竞争：写位于 [scheduler.go](../internal/scheduler/scheduler.go) `poolState.removeInstanceLocked`（原约 604 行，`p.instances = p.instances[:n-1]`，持有 `capMu`），读位于 `poolState.nextAllUnavailableDeadline`（原约 1000 行，`if p.direct || len(p.instances) == 0`，在获取 `capMu` 之前）。本地修复前执行 `go test -race -count=10 ./internal/workerregistry -run '^TestRegistryConcurrentReconcileAcquireReleaseAndStop$'` 未复现，但 CI 栈与源码确认该锁外读取成立。

**根因与修复**　`nextAllUnavailableDeadline` 在加锁前读取 `len(p.instances)`，与并发 `RemoveInstance` 在 `capMu` 内改写切片竞争。`1a84d70` 保留 `p.direct` 不可变字段的锁外快速返回，将 `len(p.instances) == 0` 判断移动到 `capMu.Lock()`/`defer Unlock()` 之后；空实例池返回值、健康截止时间、过期唤醒与定时器行为保持不变。只读审计同文件：其余 `p.instances` 读取/遍历/索引均在 `capMu` 内；`s.instances`、`rrCursor`、`localReserved` 均受 `capMu` 保护；`p.direct` 初始化后只读；`inst.pools` 在实例发布后不可变。未发现其他有明确证据的同类问题，未增加新锁或重构。

**验证**　`mise exec -- go test -race -count=50 ./internal/workerregistry -run '^TestRegistryConcurrentReconcileAcquireReleaseAndStop$'` 通过；`mise exec -- go test -race -count=10 ./internal/scheduler/... ./internal/workerregistry/...` 通过；`mise exec -- make check` 通过；`git diff --check` 通过。

## D3 · 可观测性第二轮复审

### D3-06 · P1 · Worker 执行/传输 Unavailable 被误计为 rejected_total

**状态**　已实际复现、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`2d63fa8`）。

**触发与复现**　在 `6069f04` 上运行 [TestGatewayMetricsRejectedTotalBoundary](../internal/gateway/metrics_d3_test.go) 新增子用例：Unary 执行失败、Stream 建流失败与首帧前 Recv 返回普通 `codes.Unavailable` 时，修复前 `rejected_total{reason="worker_unavailable"}=1`（3 条路径均复现）；Worker 排空、`ErrUpstreamUnavailable`、执行期间强停与传输失败都会产生普通 Unavailable，被原 `isWorkerAdmissionRejection` 仅凭映射错误码统一计为拒绝。

**根因与修复**　[grpcserver/server.go](../internal/grpcserver/server.go) 为 `ErrDraining` 准入拒绝新增 `google.rpc.ErrorInfo.reason=DRAINING` 并复用统一 `admissionStatusError`；[gateway/errors.go](../internal/gateway/errors.go) 的 `workerRejectionReason` 仅对确定性的 `invalid_request`/`model_not_found` 或与状态码匹配的结构化 ErrorInfo（ResourceExhausted + `CAPACITY_FULL`/`GPU_GUARD`/`GPU_STALE`、Unavailable + `DRAINING`）计为拒绝，普通 Unavailable、上游执行失败、传输失败与未知 ResourceExhausted 不计入；Gateway 在 Unary、Stream 建流与首帧前 Recv 三条路径使用同一判定；调度器 `ErrNoAvailableBackend` 仍由 `isSchedulerRejection` 计入拒绝。外部 HTTP/SSE 映射、D2 故障隔离、`api/`、`gen/` 不变，不匹配错误字符串。回归测试覆盖三条路径的普通 Unavailable 与结构化 DRAINING、调度无实例计数及 Worker 排空 ErrorInfo。

## D3 · 可观测性第一轮复审

### D3-01 · P1 · panic 恢复与 HTTP 指标结算顺序反转

**状态**　已实际复现、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`4043f24`）。

**触发与复现**　在 `9a3fb75` 上运行 [TestGatewayMetricsPanicSettlementOrdering](../internal/gateway/metrics_d3_test.go)：未提交响应的 panic 最终由 Recovery 返回 500，但 `requests_total` 先被指标 defer 结算为默认 `2xx`，实测 `requests_total{5xx} = 0`。同一测试同时覆盖已提交 SSE 后 panic 的保护性用例。

**根因与修复**　原 `inferenceMetricsMiddleware` 挂在 `/v1` 组内层，panic 时其 defer 先于全局 `safeRecoveryMiddleware` 执行，读到尚未写入的默认 `200`。`4043f24` 将指标中间件提升到全局且位于 Recovery 外层，仅对 `FullPath()=="/v1/chat/completions"` 生效；Recovery 先写出 500 或保持已提交的 SSE 状态，指标 defer 返回后按最终状态只结算一次。`/healthz`、404/405 与 `/metrics` 不进入推理指标。

### D3-02 · P1 · rejected_total 将所有 JSON 错误无条件计为拒绝

**状态**　已实际复现、修复并经定向测试验证，已通过 GPT 最终源码复审关闭（`4043f24`）。

**触发与复现**　在 `9a3fb75` 上运行 [TestGatewayMetricsRejectedTotalBoundary](../internal/gateway/metrics_d3_test.go)：排队超时被计为 `rejected_total{reason="queue_timeout"}=1`，Worker 执行失败被计为 `rejected_total{reason="worker_internal_error"}=1`；请求取消、`request_timeout` 与 panic 内部错误也未与执行失败区分。

**根因与修复**　原 `writeAPIError` 无差别记录所有 JSON 错误。`4043f24` 移除该处记录，改为在明确拒绝分支显式调用 `observeGatewayRejection`：入口鉴权/校验/限流、调度器 `ErrQueueFull`/`ErrCapacityFull`/`ErrNoAvailableBackend`/`ErrClosed`、本地 Worker 准入与前置校验拒绝（含流式首帧前）各计一次；取消、`queue_timeout`/`request_timeout`、远程上游 `upstream_*` 执行失败、Worker 执行失败/协议错误、内部错误与 panic 恢复均不计入。真实枚举与边界已写入 [D3 验收记录](verification/D3.md)。回归见 `TestGatewayMetricsRejectedTotalBoundary`（鉴权、队满、排队超时、Worker `CAPACITY_FULL`、Worker 执行失败、请求超时与客户端取消）。

### D3-03 · P2 · 指标文档枚举与实际注册标签不一致

**状态**　已修复并通过 GPT 最终源码复审关闭（回归测试 `19d8539`；文档已同步）。

**问题与修复**　`D3.md` 原将 `worker_rejected_total` 记为仅 `reason` 标签且遗漏 `invalid_argument`/`unknown`，实际为 `operation`（`unary`/`stream`）与 `reason`；`rejected_total` 原因列表、`requests_total` 的 `status_class`（含 `cancelled`/`unknown`）、`queue_wait_seconds` 的 outcome 枚举与四组 histogram bucket 也与代码不符。已按 [metrics_gateway.go](../internal/observability/metrics_gateway.go) 与 [metrics_worker.go](../internal/observability/metrics_worker.go) 实际注册值更正文档，并新增 `TestGenerateMetricsWorkerRejectionLabelsAndReasons` 校验 Worker 标签与真实拒绝原因。

### D3-04 · P2 · Compose 本地观测端口默认暴露全部接口且演示凭据未说明

**状态**　已修复并通过 GPT 最终源码复审关闭（`6c66780`），`docker compose config --quiet` 通过。

**问题与修复**　原 Compose 将 Grafana `3000`、Prometheus `9090`、Jaeger UI `16686` 与 Gateway `8080` 发布到所有宿主机接口，且 Grafana 演示管理员密码与匿名 Viewer 未在文档说明。现宿主机发布端口全部限定 `127.0.0.1`，容器内部使用服务名通信不变；Worker `9091` 与 Gateway `9092` 管理端口继续不发布到宿主机；README 与 D3 验收记录注明凭据仅用于本机回环演示。

### D3-05 · P2 · 验收证据引用不存在的测试名且未区分自动化与人工验证

**状态**　已修正并通过 GPT 最终源码复审关闭（补齐测试 `19d8539`；文档已同步）。

**问题与修复**　原 D3 矩阵多处引用不存在的测试函数名，并把 Compose 人工分步记录表述为已通过实测。已改用真实测试名，补齐管理端口/OTel 配置校验、OTel 关闭 noop、公开端口不暴露 `/metrics` 与 Worker 拒绝指标测试；矩阵逐项标注自动化/人工证据，实验 A/B/C 明确为实施阶段人工分步记录，本轮未重跑全栈实验，仅以 `docker compose config --quiet` 校验配置；未验证项集中记录于 [D3 验收记录](verification/D3.md) 第 5 节。

## D2 · 静态多 Worker 路由与健康探测

### D2-01 · P1 · 探测解锁后发布结果与推理故障隔离之间的乱序竞争

**状态**　已实际运行期复现、修复并通过 GPT 最终复核关闭（`42e871c`）。

**触发与复现**　在 `55bec57` 上运行 `TestProberP1_01PublishRaceAfterEpochCheckDoesNotReopenFailedInstance`：第 2 次探测在 `st.mu` 内通过 `epoch` 校验并解锁后、进入 `onChange` 之前被同步屏障阻塞；期间推理故障调用 `ReportFailure` 先行写入 `available=false`，随后放行第 2 次探测的迟到通知，下游状态被错误重新开放为 `available=true`（`delayed probe 2 notify reopened failed instance in downstream sink after ReportFailure`）。

**根因与修复**　原 `Prober` 仅在自身 `st.mu` 内检查 `epoch`，释放锁后再调用 `p.notify`，无法约束并发通知到达 `Scheduler` 的最终顺序。`42e871c` 将 `epoch` 统一为每实例严格单调递增的 `version uint64`（`Prober` 每次探测结果与 `ReportFailure` 均递增 `version` 并通过 `HealthUpdate` 传出），由 [Scheduler.UpdateInstanceHealth](../internal/scheduler/scheduler.go) 在 `capMu` 临界区内拒绝 `update.Version <= inst.healthVersion` 的乱序旧更新。回归见 `TestProberP1_01PublishRaceAfterEpochCheckDoesNotReopenFailedInstance` 与 `TestSchedulerP1_01RejectsOutOfOrderStaleHealthVersion`。

### D2-02 · P1 · 仅在探测期校验 5 秒新鲜度导致两轮探测间出现过期派发窗口

**状态**　已复现、修复并通过 GPT 最终复核关闭（`42e871c`、`59ba402`）。

**根因与修复**　原实现仅在 `validateProbeResponse` 探测时判断 5 秒新鲜度，`Scheduler.tryReserveFor` 只检查 `inst.available`，若快照仅剩 `100ms` 有效期且后续未及时探测，推进时钟越过 5 秒边界后仍可派发；同时 `runInstanceLoop` 使用 `timer.Reset` 导致单轮探测耗时叠加到 1 秒周期中。`42e871c` 在 `HealthUpdate` 中传递 `StatusValidUntil` 与独立的 `GPUValidUntil`，由 `Scheduler` 在 `capMu` 派发临界区按最新时钟复核（保留 `gpu_stale` 语义）并复用池级唯一定时器在快照到期时及时唤醒排空等待队列，同时将探测循环改为 `time.NewTicker`。第二轮复审进一步发现：若 `dispatchFront` 与 `armTimer` 之间最后一个健康实例恰好过期，`nextAllUnavailableDeadline()` 返回零值会漏掉立即重检并使等待者误等至 `504`；后续补充修复为 `!hasAvailable` 时返回 `now`，触发池级 timer 立即重新调度并排空队列（无空转、保留 `direct` 池与无截止时间实例语义）。回归见 `TestSchedulerP1_02SnapshotExpiryBlocksDirectAndQueuedDispatch` 与 `TestSchedulerD2_02NextAllUnavailableDeadlineReturnsNowWhenAllExpired`。

### D2-03 · P1 · 重复连接管理导致生产未使用的 Pool 仅被测试覆盖

**状态**　已清理、补齐生产路径验证并通过 GPT 最终复核关闭（`7a89402`）。

**根因与修复**　D2 初版新增的 `internal/workerclient/pool.go` 未被 [cmd/gateway/main.go](../cmd/gateway/main.go) 调用（`main.go` 自行维护 `clients` 映射与 `closeAllClients`），导致 `TestPoolReuseNoFallbackAndPartialInitCleanup` 仅验证了死代码路径。`7a89402` 删除 `pool.go` 与测试专用 `onCloseHook`，保留 `cmd/gateway/main.go` 作为唯一连接所有者，并将部分初始化失败回收、多实例复用关闭与 `staticWorkerResolver` 未知 ID 禁回退测试迁移至 [cmd/gateway/main_test.go](../cmd/gateway/main_test.go)（`TestRunWithDepsMultiWorkerPartialInitCleanupAndResolverNoFallback`）及 `TestClientSingleConnReusedAcrossRPCAndHealth`。

### D2-04 · 测试陷阱 · 三进程集成测试中 Gateway 早于 Worker 绑定端口发起首轮探测

**状态**　已在 `-race -count=3` 中实测复现、修复并通过 GPT 最终复核关闭（`55bec57`）。

**触发与修复**　原三进程测试并发启动双 Worker 与 Gateway，`gateway-d2` 早于 `worker-a` 监听完成 `1.8ms` 即发起首轮探测导致 `worker-a` 首轮失败、`worker-b` 提前 1 秒就绪，并发双路请求全部落到 `worker-b`（`seenA=false seenB=true`）。`55bec57` 改为先确认双 Worker `Health SERVING` 再启动 Gateway，并在有界窗口内容错两独立探测协程的毫秒级错峰。

### D2-05 · P2 · RouterConfig 旧单节点字段仅由历史测试使用

**状态**　已在 C2/C4 阶段清理收敛并通过 GPT 复核关闭（`83d65c4`、`3f35f24`）。

**说明**　`RouterConfig.WorkerClient`、`StreamClient` 与 `legacySingleWorkerResolver` 已从生产 [router.go](../internal/gateway/router.go) 移除，8 个历史测试文件统一迁移至 `internal/gateway/router_test.go` 的测试辅助函数 `fixedWorkerResolver`；同时 `3f35f24` 移除了无生产调用的 `Scheduler.SetInstanceAvailable`、`Prober.ProbeOnce` 与 `Prober.IsAvailable`。

## D1 · Worker GPU 显存保护

### D1-01 · P1 · 采样器有界等待后同步关闭 Reader 导致停机重新进入无界阻塞

**状态**　已实际运行期复现、修复并通过 GPT 第二轮复核（`db2e36c`；`fd19509` 进一步将 NVML 切换为官方 `go-nvml` 绑定并保留单所有者停机模型）。

**触发与复现**　在 `df4e5e8` 上使用持锁阻塞测试替身 `lockedBlockingReader`（模拟 `nvmlReader` 中 `ReadMemory` 与 `Close` 争抢同一把 `r.mu` 的行为）运行 `TestSamplerBoundedShutdownWhenReadMemoryOrCloseBlocks`：取消采样器上下文并经 `Wait(50ms)` 正常超时返回后，调用 `sampler.Close()`（对应 `cmd/worker/main.go` 退出时的 `defer gpuSampler.Close()`）在 200ms 内未返回（`sampler.Close() blocked after Wait timeout while ReadMemory held lock`），导致 Worker 的有界停机失效。

**根因**　`nvmlReader.ReadMemory` 持 `r.mu` 执行同步 C 调用（原手写 CGO，现为官方 `go-nvml` 的 `GetMemoryInfo`），而 `nvmlReader.Close` 同样需要 `r.mu` 以避免与在途采样并发 `nvml.Shutdown`；原 `Sampler` 将 `Close()` 留在调用方 `defer` 同步执行，即使 `Wait(waitCtx)` 已超时退出，主协程退出时仍会因争抢 `r.mu`（或 `Reader.Close()` 自身阻塞）再次进入无界等待。

**修复与回归**　`db2e36c` 在 [sampler.go](../internal/gpuguard/sampler.go) 与 [cmd/worker/main.go](../cmd/worker/main.go) 将 Reader 生命周期收归单所有者模型：采样器未启动（如启动期监听失败）时由 `defer Close()` 同步关闭 Reader；一旦 `Start(ctx)` 启动成功，Reader 关闭完全移交唯一后台采样协程在循环退出后串行执行，关闭完成后才关闭 `doneCh`，此后外部 `Close()` 绝不再同步调用 `reader.Close()`。回归测试见 [guard_test.go](../internal/gpuguard/guard_test.go) 的 `TestSamplerBoundedShutdownWhenReadMemoryOrCloseBlocks` 与 [cmd/worker/main_test.go](../cmd/worker/main_test.go) 的 `TestWorkerRunWithGPUSamplerShutdownBoundaries`（覆盖正常停机、监听失败、ReadMemory 持锁阻塞及 Reader.Close 阻塞四条路径）。

**遗留限制**　Go 无法强杀阻塞在同步 C 函数中的单个 OS 线程；当底层驱动彻底卡死导致 `Wait` 超时，Worker 记录告警并返回非零退出码交由操作系统回收进程资源。

### D1-02 · P1 · nvidia-smi 子进程派生孙进程继承管道导致超时控制失效

**状态**　开发期实际复现并修复（`d22bbab`）。

**触发与复现**　在 D1 开发期首次运行 `TestSMIReaderExecAndTimeout`（受控脚本 `#!/bin/sh\nsleep 10\n`，`WithSMITimeout(80ms)`）时，`exec.CommandContext` 仅向 `/bin/sh` 发送 `SIGKILL`，未终止继承了 stdout/stderr 管道的孙进程 `sleep 10`，导致 `cmd.Wait()` 阻塞满 `10.00s` 失败（`slow nvidia-smi took 10.003577532s, expected bounded timeout`）。

**根因与修复**　`exec.CommandContext` 默认只终止直接子进程 PID，不清理其进程组，且 `bytes.Buffer` stdout/stderr 管道需等所有持有写端的进程退出才会 EOF。`d22bbab` 新增 [smi_unix.go](../internal/gpuguard/smi_unix.go) 设置 `SysProcAttr{Setpgid: true}` 与 `cmd.Cancel` 向整组发送 `syscall.Kill(-pid, SIGKILL)`，并在 [smi.go](../internal/gpuguard/smi.go) 增加 `cmd.WaitDelay = 200ms` 兜底管道回收；修复后 10 轮 `-race` 降至 `1.88s` 全部通过。

### D1-03 · P2 · 未启动 Sampler 并发 Close 时的返回时机与 closeErr 同步缺口

**状态**　GPT 第二轮静态复核记录（低影响 P2，后续维护项，本轮不扩大修复范围）。

**风险说明**　在 [sampler.go](../internal/gpuguard/sampler.go) 中，若两个 goroutine 对**尚未调用 `Start`** 的同一个 `Sampler` 并发执行 `Close()`，第一个调用方在解锁后执行 `s.reader.Close()` 并写入 `s.closeErr`，第二个调用方在锁内看到 `closed == true` 后可能先于底层 `reader.Close()` 完成返回 `nil`，且对 `closeErr` 的读写缺少同步。

**影响边界**　当前生产装配（[cmd/worker/main.go](../cmd/worker/main.go)）仅由主流程单次 `defer gpuSampler.Close()` 调用，不存在未启动态并发 `Close()` 路径；保留作为后续维护记录，必要时可用 `sync.Once` + 完成通道或持锁同步收口。

## C1 · Gateway 单层有界 FIFO 队列与容量原子预留

### C1-02 · P1 · 逐请求入队观测回调/消费协程导致的调度阻塞、停机挂起与 Lease 滞留

**状态**　历经三轮复现与方案演进，最终于 `9366961` 彻底移除生产逐请求入队日志回调机制，已修复并经 GPT 最终复核确认关闭。

**三轮触发与复现演变**　1）第一轮（`fd836c7`）：`runLoop` 内同步调用 `Config.OnEnqueue` 执行 `logger.Info`，注入阻塞回调后实测 `Submit(B)` 与 `Scheduler.Close()` 均超过 `200ms` 无法返回。2）第二轮（`5868f99`）：拆出 `cmd/gateway/main.go` 独立日志消费协程及 `defer { close(eventStop); eventWG.Wait() }`，在真实 `slog.NewJSONHandler` + 阻塞 Writer 下实测共享 Handler 互斥锁阻塞其他日志、B 超时未返回、`runWithDeps` 卡在 `httpserver.Serve` / `eventWG.Wait()`。3）第三轮（`baf64ad`）：改由 `SubmitWithEnqueueNotify` 在 HTTP 请求协程同步触发 `onEnqueued` 日志后，独立复现 `TestSchedulerR3P1BlockedOnEnqueuedStallsLeaseReleaseRepro`：A 释放后 `runLoop` 向 B 的 `resultCh` 颁发唯一 Lease（`Running=1, Queued=0`），但 B 卡在阻塞 Writer 上既无法接收 Lease 也无法响应 `ctx.Done()` 归还，导致取消 B 后请求 C 在 `200ms` 内失败（`after cancel, C err=scheduler: request deadline exceeded running=1 queued=0`；放行日志后 `running=0`）。

**根因与最终处理**　三轮问题的共同根源在于为测试观测强行在调度入队热路径引入逐请求同步日志/回调机制。`9366961` 彻底删除 `SubmitWithEnqueueNotify`、`waiter.enqueuedCh`、`EnqueueEvent`、`Config.EnqueueEvents` 及 Gateway 的 `gateway request queued` 同步入队日志，恢复单一简洁的 `Scheduler.Submit(ctx, poolName, reqDeadline)` 路径——调度循环与 `Submit` 等待路径均不执行任何日志 I/O 或外部回调，从根源消除入队日志阻塞调度循环、停机收口或滞留已颁发 `Lease` 的风险。测试职责重新明确分层：包级严格 FIFO 与取消/预留验证由 [scheduler_test.go](../internal/scheduler/scheduler_test.go)（含 `TestSchedulerC1_02CancelAfterQueuedLeaseDispatchImmediatelyFreesForNext`）负责；Gateway 真实 TCP 队列深度、严格 FIFO 与 `429 queue_full` 由 [scheduler_c1_test.go](../internal/gateway/scheduler_c1_test.go) 直接通过 `Scheduler.PoolSnapshot` 验证；跨进程 [c1_scheduler_test.go](../tests/integration/c1_scheduler_test.go) 改用超额并发提交（容量 `1`、队列 `2` 下并发提交 B/C/D，放行 A 前必有恰好 1 条快速返回 `429 queue_full`）完成无 sleep、无入队日志的确定性双进程背压、取消、超时、停机与恢复验收。

### C1-01 · P1 · 调度循环过期时间快照与锁前检查至原子预留之间的窗口

**状态**　已分两轮实际复现并修复（`8d949f4`、`e2881af`、`e965d75`），已修复并经 GPT 最终复核确认关闭。

**触发与复现**　1）第一轮在 `fd836c7` 上运行 `TestSchedulerP1_01StaleNowRepro`，同轮复用早期 `now` 快照导致已超期 `2s > 1s` 的等待者取得有效 `Lease`。2）第二轮在 `5868f99` 上运行白盒锁窗口复现 `TestSchedulerR2P1_01LockWindowRepro`（`direct=true, capacity=1`，先持 `capMu` 让 `dispatchFront` 在锁前读到未过期时间，解锁前推进时钟至 `base+2s`）：实测 `2s elapsed before lock acquired; maxQueueWait=1s lease=true err=<nil>`，确认锁前 `head.waitErr(now)` 与后续 `tryReserve()` 获取 `capMu` 之间仍存在过期窗口。

**根因**　第一轮修复虽然在每步重读了 `p.sched.now()`，但 `dispatchFront` 仍在 `capMu` 外完成时间校验后再先后两次加锁执行 `hasAvailableBackend` 与 `tryReserve`，锁等待期间时钟跃过截止或上下文取消时仍会递增容量并颁发 `Lease`。

**修复与回归**　`e965d75` 在 [internal/scheduler/scheduler.go](../internal/scheduler/scheduler.go) 引入 `tryReserveFor(w *waiter, queued bool)`，将停机检查、最新 `p.sched.now()` 取消/截止复核（区分直接准入 `preDispatchErr` 与排队等待 `waitErr`，双预算均到期时按先到期预算一致归类，客户端 `context.Canceled` 最高优先）、可用后端检查与 `pool.running`/`inst.localReserved` 递增合并到单一不可分割 `capMu` 临界区内，同时合并了 `hasAvailableBackend` 与 `tryReserve` 的重复加锁与实例扫描，并在 `Config.Now` 契约中明确注入时钟必须纯粹、快速、不可重入（严禁锁内回调 `Scheduler` 或执行阻塞操作）。回归见 [scheduler_test.go](../internal/scheduler/scheduler_test.go) 的 `TestSchedulerP1_01FreshClockChecksAtDispatchAndBudgetClassification` 与白盒锁窗口测试 `TestSchedulerC1_01CriticalSectionRechecksDeadlineAndCancel`（覆盖 `direct=true` 远程池、本地实例池、排队超时、总超时、双预算到期、客户端取消与直接准入）。

## B3 · 取消传播与跨层资源回收

### B3-02 · P1 · 并发取消测试存在裸 channel 等待、清理逆序挂死风险与空转断言

**状态**　已在第一轮复审后全面治理并验证（`13e66ef`、`3fea199`、`eb3af18`、`bebf907`），经 GPT 第二轮复审确认关闭。

**问题与根因**　1）第一版 B3 测试在 [cancel_test.go](../internal/backend/cancel_test.go)、[cancel_b3_test.go](../internal/grpcserver/cancel_b3_test.go)、[cancel_b3_test.go](../internal/gateway/cancel_b3_test.go) 与 [b3_cancellation_test.go](../tests/integration/b3_cancellation_test.go) 中存在 `<-entered`、`<-eCh`、`<-resCh`、`<-outCh`、`<-bodyCh` 等无界裸等待及未设上界超时的 HTTP/gRPC Context；一旦测试在失败路径提前退出，未释放的屏障与 `t.Cleanup` LIFO 顺序可能导致 `httptest.Server.Close()` 或 `grpcSrv.Stop()` 挂起至全局超时。2）`grpcserver` 的 `if out.eof && out.err != nil` 因前序分支立即返回属于无法同时成立的逻辑空转断言，且 Gateway 仅靠客户端 `io.ReadAll` 无法独立证明服务端未尝试写出重复终态或冲突日志。

**修复与验证**　1）为所有网络/协程/同步屏障等待增加最小有界辅助函数（同时监听早退结果通道与超时上界，绝不重复消费结果通道），为阻塞执行器与 `httptest.Server` 补齐先放行后关闭的异常清理路径，并新增 `TestB3BoundedWaitFailsFastOnEarlyExitAndTimeout` 自证提前失败/超时在数十毫秒内报错返回；2）`grpcserver` 改为标准拦截器直接观测服务端返回次数与错误并覆盖正常先完成、取消先发生、同步屏障竞争三种顺序；`gateway` 增加透传 `Unwrap()` 与 `FlushError()` 的 `observingResponseWriter` 及 `capturingSlogHandler`，在服务端直接区分“尝试写入”与“经 `FlushError()==nil` 成功刷出”，验证绝无重复 `[DONE]`、绝不同时输出 `[DONE]` 与 error、绝不同时记录冲突终态。

### B3-01 · P1 · 流式读取器在已缓存多帧、读取后取消窗口或上游提前 EOF 时未优先返回上下文错误

**状态**　已分两轮实际复现、隔离负向验证并修复（`82f1be1`、`13e66ef`），经 GPT 第二轮复审确认关闭。

**触发与复现**　1）在 `a0e45ab` 上运行 `TestOpenAICompatStreamRecvContextEntryBufferedAndEOFRace` 与 `TestOllamaExecutorStreamStopsBufferedFramesAfterCancel`：`bufio.Reader` 预读后续帧时取消后仍继续吐出 `buffered-second` 与 Ollama 第 2 帧。2）第一轮复审指出初版 EOF 用例使用已过期 Context 仅命中了循环入口检查而未进入 `if eof` 分支；`13e66ef` 改用可控 `callbackReader` 构造“入口 ctx 有效 -> 进入 `Reader.Read()` -> `Read` 期间取消/到期 -> 返回干净 `io.EOF`”，并在隔离临时副本中仅移除 `if eof` 的 `s.ctx.Err()` 检查、保留入口检查后，两条 EOF 竞态用例均复现失败（返回 `upstream sse stream ended before [DONE]` 而非 `Canceled`/`DeadlineExceeded`）。3）P2-02 进一步使用 `callbackReader` 在 `c58348f` 未改代码前复现读取后取消窗口：`Read` 期间取消但仍返回完整 SSE/NDJSON 时，`OpenAICompatStream.Recv()` 吐出过期 `delta` 与 `[DONE]` `FinalChunk`，`OllamaExecutor.GenerateStream` 发射 1 条过期帧。

**根因**　[OpenAICompatStream.Recv](../internal/backend/openai_http.go) 与 [OllamaExecutor.GenerateStream](../internal/backend/ollama.go) 原先未在循环入口、`if eof` 分支及 `Read` 完成后解析输出前检查上下文状态。

**修复与回归**　`82f1be1` 补齐循环入口与 `if eof` 上下文优先检查；`13e66ef` 进一步在 `readNextSSEData()` / `readBoundedLine()` 返回后、解析/输出任何帧前检查 `ctx.Err()`，确保关闭响应体并返回上下文错误而不引入额外 goroutine 或轮询。回归见 [cancel_test.go](../internal/backend/cancel_test.go) 的 `TestOpenAICompatStreamRecvContextEntryBufferedAndEOFRace`（含入口取消、缓冲取消、Read 期间取消/到期 EOF 竞态与正常提前 EOF 对照组）与 `TestStreamPostReadCancellationWindowClosesStaleFrames`（已 30 轮 `-race` 通过）。

## B2 · 模型后端接入（Ollama 与远程兼容 HTTP）

### B2-10 · 已知限制 · 真实模型延迟高于本地与远程默认超时初值

**状态**　已知限制，已补充真实模型超时配置说明（`19b2e65`），保留现有默认初值。

**观察事实**　Gateway 默认端到端超时初值为本地池 `10s`（`INFERGATE_GATEWAY_REQUEST_TIMEOUT`）与远程池 `14s`（`INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT`）。在 `80aff7b` 真实模型验收（[docs/verification/B2.md](verification/B2.md)）中，CPU 推理 `qwen2.5:0.5b` 单次耗时 `12.475936s`–`13.255345s`，DeepSeek 单次耗时 `1.964258s`–`44.869708s`，超过默认初值；实际验收通过显式配置 `180s` 与 `120s` 完成。

**取舍与说明**　保留既有 `10s`/`14s` 工程初值，不据少量单次验收样本推导统一生产超时策略；已在 [SPEC.md](SPEC.md) 与 [README.md](../README.md) 明确说明在真实 CPU 推理或高延迟远程模型场景下需显式覆盖超时环境变量。

### B2-09 · 观察项 · 远程模型默认思考模式与可见输出 Token 差异

**状态**　已知现象，原因待确认；当前暂不引入厂商专有参数。

**观察事实**　在 `80aff7b` 真实 DeepSeek Stream 验收（`deepseek-flash`，[docs/verification/B2.md](verification/B2.md)）中，响应返回 `prompt_tokens=40`、`completion_tokens=393`、`total_tokens=433`、`finish_reason=stop`，耗时 `44.869708s`，但客户端看到的可见输出文本较短。

**边界与取舍**　本次验收未检查上游原始 `reasoning_tokens` 明细，因此差异原因保持待确认；当前不添加 DeepSeek 专有请求参数，维持通用 OpenAI 兼容协议不变。

### B2-08 · P2 · Ollama CPU 推理线程数敏感性

**状态**　配置实现（`19b2e65`）、离线与受控双进程验证、用户真实 Ollama 链路复测（`74d6425`）及 GPT 审核均已完成。

**实验环境与短样本**　Debian WSL、Intel Core Ultra 5 225H（14 个可用逻辑 CPU）、WSL 内存 `15 GiB`、Ollama `0.40.26`、`qwen2.5:0.5b`（CPU 推理、`num_predict=8`、`temperature=0`）。用户通过 Ollama API `options.num_thread` 实测单次短样本速率：`1` 线程 `39.12 tokens/s`、`2` 线程 `60.58 tokens/s`、`4` 线程 `98.37 tokens/s`、`6` 线程 `118.79 tokens/s`、`8` 线程 `133.58 tokens/s`、`14` 线程 `0.70 tokens/s`。

**边界说明**　上述短样本仅表明当前机器存在显著线程数敏感性，尚未证实具体硬件/大小核或 WSL 调度根因；不能断言 `8` 线程为所有机器的最佳配置，也不得将短样本速率或不同缓存/输入条件下的复测耗时换算为正式性能提升倍数。

**实现与回归**　`19b2e65` 在 [worker.go](../internal/config/worker.go)、[ollama.go](../internal/backend/ollama.go) 与 [cmd/worker/main.go](../cmd/worker/main.go) 新增可选启动变量 `INFERGATE_WORKER_OLLAMA_NUM_THREAD`（单位：线程数，范围 `[1, math.MaxInt32]`）：未设置时不在 Ollama 请求 JSON `options` 中写入 `num_thread`（不硬编码默认值、不按 CPU 数自动猜测）；显式设置时仅作用于 Ollama Unary 与 Stream 路径，不影响 Mock/远程池及 `INFERGATE_WORKER_MAX_CONCURRENCY` 并发上限，并禁止外部 OpenAI 请求覆盖。离线与双进程受控回归见 [worker_test.go](../internal/config/worker_test.go)、[ollama_test.go](../internal/backend/ollama_test.go) 与 [b2_backends_test.go](../tests/integration/b2_backends_test.go)（`TestGatewayWorkerOllamaNumThreadPropagation`）；用户于 `74d6425` 以 `INFERGATE_WORKER_OLLAMA_NUM_THREAD=8`、`max_tokens=8`、本地超时 `60s` 完成真实链路功能复测（Unary HTTP `200` `total_tokens=38` `finish_reason=stop` `1.151303s`；Stream `8` 增量 `total_tokens=44` `finish_reason=length` 独立 `usage` + 唯一 `[DONE]` `0.098497s`，详见 [docs/verification/B2.md](verification/B2.md)）。

### B2-07 · P1 · Ollama 流式终帧在 usage 校验前提前发送文本增量

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`53131e2`）。

**触发与复现**　在 `3d052d4` 上不修改生产代码运行 `TestOllamaExecutorStreamFinalValidatesUsageBeforeEmittingDelta`：1）单帧 `done=true` 同时携带合法 `assistant` 文本与负数 token（`-1`）或 `MaxInt64+1` 溢出时，旧逻辑在报错前提前发射 `emitted = 1` 条 delta（会导致 Gateway 提前提交 HTTP 200，将首帧前 502 JSON 退化为首帧后错误）；2）已有合法首帧后，非法终帧携带的尾文本仍被提前发出（`deltas=2 text="合法首片非法尾文本"`）。

**根因**　[OllamaExecutor.GenerateStream](../internal/backend/ollama.go) 在 `done=true` 分支先调用 `emit` 发送 `chunk.Message.Content`，之后才调用 `buildOllamaUsage` 校验负数与 `int64` 求和溢出。

**修复与回归**　`53131e2` 将 `done=true` 分支调整为先完整校验 `message.role`、单帧内容存在性与 `buildOllamaUsage`，全部通过后再按需 `emit` 文本增量并暂存 `FinalChunk` 等待正常 EOF；保留单帧正常文本、单帧显式空串、已有增量后的合法尾文本、`usage` 缺失与 `MaxInt64+0` 等全部合法行为。回归用例见 [ollama_test.go](../internal/backend/ollama_test.go) 的 `TestOllamaExecutorStreamFinalValidatesUsageBeforeEmittingDelta` 及真实双进程集成测试 [b2_backends_test.go](../tests/integration/b2_backends_test.go) 的 `TestGatewayWorkerOllamaStreamInvalidFinalUsageBoundaries`。

### B2-06 · P1 · 远程单候选 choice.index 非零、非法 SSE 媒体类型与空 choice 未被严格拦截

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`852d95a`）。

**触发与复现**　在 `2dea088` 上运行 `TestOpenAICompatStrictSSEBoundariesIndexesAndMIME`：1）Unary 与 Streaming 返回 `choices[0].index = 1`（或流中途从 `0` 切换为 `1`）时均返回 `err = nil`；2）流式响应头为 `Content-Type: text/event-stream-evil` 时被 `strings.HasPrefix` 放行建流；3）`{"choices":[{"index":0}]}`（缺失 `delta`/`finish_reason`/`usage`）被静默跳过。

**根因**　[openai_http.go](../internal/backend/openai_http.go) 原先仅检查 `len(choices)` 而未校验 `choice.Index`，建流头检查采用前缀匹配而非 `mime.ParseMediaType`，且流式循环在 `choice.Delta == nil` 时直接继续读取下一帧。

**修复与回归**　`852d95a` 将 `openAIRespChoice.Index` 与 `openAIStreamChoice.Index` 改为 `*int`，显式非零索引一律返回 `UpstreamErrProtocol`（兼容单候选省略 `index` 按 `0` 处理，并保留 `choices:[]` 尾 `usage` 事件）；建流头改用 `mime.ParseMediaType` 精确比对 `text/event-stream`；拒绝缺失 `delta`/`finish_reason`/`usage` 的空 choice 帧。回归见 [openai_http_test.go](../internal/backend/openai_http_test.go) 的 `TestOpenAICompatStrictSSEBoundariesIndexesAndMIME`。

### B2-05 · P1 · 远程流式 ToolCallDelta 缺失 index 时误用事件内数组下标推断

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`852d95a`）。

**触发与复现**　在 `2dea088` 上运行 `TestOpenAICompatStrictSSEBoundariesIndexesAndMIME/P1-04...`：当流式 `tool_calls` 分片省略 `index` 字段时，`convertRemoteStreamDelta` 使用当前帧内的切片下标 `i`（即 `0`）替代跨事件的 `tool_call index`，导致后续仅含第 2 个工具调用的分片被静默拼接到 `index=0`。

**根因**　[convertRemoteStreamDelta](../internal/backend/openai_http.go) 对 `tc.Index == nil` 默认回退为 `int32(i)`，违反多工具调用跨帧按显式 `index` 归并的契约。

**修复与回归**　`852d95a` 强制要求每条流式 `tool_calls` 分片提供非负显式 `index`（`tc.Index != nil && *tc.Index >= 0`），缺失或负数立即返回 `UpstreamErrProtocol`；同时将 `arguments` 改为严格字符串/null 解析并兼容合法空参数分片。回归见 [openai_http_test.go](../internal/backend/openai_http_test.go) 的 `TestOpenAICompatStrictSSEBoundariesIndexesAndMIME`。

### B2-04 · P1 · 远程 SSE 在 EOF 分支派发未由空行终止的事件且按载荷计数易受短行放大

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`852d95a`）。

**触发与复现**　在 `2dea088` 上运行 `TestOpenAICompatStrictSSEBoundariesIndexesAndMIME/P1-03...`：1）`finish_reason` 后收到无尾空行的 `data: [DONE]` 或 `data: [DONE]\n` 直接 EOF 时，旧逻辑在 `io.EOF` 分支仍将缓存的 `dataLines` 作为合法事件返回，错误吐出 `FinalChunk` 伪造成功；2）`event: error\ndata: [DONE]` 无空行 EOF 时绕过了 `eventError` 校验；3）`[][]byte` 按载荷计数时，大量极短 `data:\n` 行可造成切片头内存放大并逃避 `maxEventBytes`。

**根因**　[readNextSSEData](../internal/backend/openai_http.go) 在 `io.EOF` 分支直接返回 `bytes.Join(dataLines, "\n")` 而未要求空行结束事件，且未在 EOF 分支检查 `eventError`。

**修复与回归**　`852d95a` 严格遵守 SSE 事件空行边界：在 `io.EOF` 时若存在未结束的 `hasData` 或 `eventError` 立即返回 `UpstreamErrProtocol`；改用单一 `bytes.Buffer` 并按原始行总字节数（`eventRawBytes`）施加 `maxEventBytes` 硬上限。回归见 [openai_http_test.go](../internal/backend/openai_http_test.go) 的 `TestOpenAICompatStrictSSEBoundariesIndexesAndMIME` 与 [remote_pool_test.go](../internal/gateway/remote_pool_test.go) 的 `TestGatewayRemoteSSETruncatedDoneEmitsSSEErrorNotDone`。

### B2-03 · P1 · Ollama 流式非法事件被自动补全为合法 assistant 首帧及 usage 求和溢出

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`350c743`）。

**触发与复现**　在 `2dea088` 上运行 `TestOllamaExecutorStrictStreamValidationAndUsageOverflow`：1）上游返回 `{}`、`{"done":false}`、缺失 `done`、`message` 缺失 `role` 或 `content` 时，旧实现自动合成 1 条 `DeltaChunk{Role:"assistant"}` 首帧，甚至对 `{}\n{"done":true}` 返回 `nil` 伪造成功；2）`prompt_eval_count = math.MaxInt64` 且 `eval_count = 1` 时 `buildOllamaUsage` 静默发生 `int64` 有符号加法溢出得到负数 `total_tokens`。

**根因**　[ollama.go](../internal/backend/ollama.go) 中 `ollamaChatResponse.Done` 使用普通 `bool` 无法区分缺失与 `false`，且 `!roleSent` 在未校验 `Message` 合法性前就自动填补 `Role="assistant"`；`buildOllamaUsage` 未检查 `math.MaxInt64 - *evalCount` 上界。

**修复与回归**　`350c743` 将 `Done` 改为 `*bool` 强制校验每条帧显式携带 `done`；非终态（`done=false`）必须包含 `message.role == "assistant"` 与非 nil `content`（保留合法空串 `""`）；终态（`done=true`）首帧流同样须携带合法 `assistant` 消息，严禁自动合成角色帧；`buildOllamaUsage` 增加 `int64` 溢出检查。回归见 [ollama_test.go](../internal/backend/ollama_test.go) 的 `TestOllamaExecutorStrictStreamValidationAndUsageOverflow`。

### B2-02 · P1 · 远程池启用时未禁止复用 Gateway 对外 API Key

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`11e3d87`）。

**触发与复现**　在 `2dea088` 上将 `INFERGATE_GATEWAY_REMOTE_API_KEY` 设为与 `INFERGATE_GATEWAY_API_KEY` 相同值运行 `LoadGateway()`，旧实现返回 `err = nil` 放行启动，违背 SPEC 网关对外凭据与上游凭据严格隔离的要求。

**根因**　[loadOptionalRemotePool](../internal/config/gateway.go) 未传入网关对外密钥进行相等性拒绝校验。

**修复与回归**　`11e3d87` 将 `gatewayAPIKey` 传入 `loadOptionalRemotePool`，使用 `subtle.ConstantTimeCompare` 拒绝两密钥相同并仅报错字段名（绝不输出密钥原文）。回归见 [gateway_test.go](../internal/config/gateway_test.go) 的 `TestLoadGatewayRemotePoolConfigAndConflicts` 与 [cmd/gateway/main_test.go](../cmd/gateway/main_test.go) 的 `TestGatewayRunConfigErrorsNeverLeakSecretsToLogs`。

### B2-01 · P0 · 配置 URL 解析失败经 `%w` 输出原始 URL 导致凭据或查询参数泄露

**状态**　已在单测中实际复现、修复并经 GPT 第三轮复核关闭（`11e3d87`）。

**触发与复现**　在 `2dea088` 上为 `INFERGATE_GATEWAY_REMOTE_BASE_URL` 或 `INFERGATE_WORKER_OLLAMA_BASE_URL` 传入包含非法百分号转义与模拟凭据/查询参数的 URL（如 `https://user:<marker>@api.example.com/%zz?token=<marker>`），`LoadGateway()` 与 `LoadWorker()` 返回的错误及启动错误日志均完整打印出原始 URL 与 `<marker>`。

**根因**　[validateHTTPBaseURL](../internal/config/validate.go) 在 `url.Parse(raw)` 失败时使用 `%w` 包装 `*url.Error`，而 Go 标准库 `url.Error.Error()` 会原样拼接整个原始 URL 字符串。

**修复与回归**　`11e3d87` 移除 `validateHTTPBaseURL`（以及 `validateDialAddr` / `validateListenAddr`）中对底层原始地址/URL 错误的 `%w` 透传，仅返回包含环境变量名的脱敏错误说明。回归见 [gateway_test.go](../internal/config/gateway_test.go)、[worker_test.go](../internal/config/worker_test.go)、[cmd/gateway/main_test.go](../cmd/gateway/main_test.go) 与 [cmd/worker/main_test.go](../cmd/worker/main_test.go) 的敏感标记防泄露测试。

## B1 · 流式推理与 SSE 背压

### B1-06 · P1 · 首帧前 SetWriteDeadline 返回普通错误导致 Gin 默认提交空 HTTP 200

**状态**　已在真实 Gin Engine 包装单测中实际复现、修复并完成验收（`7e0e3c6`）。

**触发与复现**　在 `8feae8f` 上不修改生产代码，运行 `TestStreamSetWriteDeadlineFailureFailsClosed`（补充状态码断言后）及 `TestStreamPreCommitSetWriteDeadlineErrorNeverReturns200`（覆盖 HTTP/1.1 首帧 delta、零 delta 仅 `final+EOF` 与 HTTP/2 三种场景，底层 Writer 可记录 `WriteHeader` 且 `SetWriteDeadline` 返回非 `http.ErrNotSupported` 普通错误）：4 组首帧前用例均实测提交 `status = 200` 空正文响应。

**根因**　Gin v1.13.0 `handleHTTPRequest`（`gin.go:825`）在业务 Handler 返回后会执行 `c.writermem.WriteHeaderNow()`，而 `responseWriter.reset` 将默认状态初始化为 `http.StatusOK`（200）。旧实现 [writeFrameWithDeadline](../internal/gateway/stream.go) 与 `handleWriteError` 仅对 `http.ErrNotSupported` 走 `failStream` 返回 500，对 `SetWriteDeadline` 返回的普通错误仅取消 RPC 并直接返回，未在首帧前设置非成功状态码，导致 Gin 补交空 HTTP 200。

**修复与回归**　`7e0e3c6` 在 [stream.go](../internal/gateway/stream.go) 引入 `writeDeadlineError` 区分 `SetWriteDeadline` 普通错误与能力不支持、预算耗尽、客户端取消及实际 `Write/Flush` 失败：首帧前发生时取消上游 RPC、对 HTTP/1.x 设置 `Connection: close`（HTTP/2 遵守 RFC 9113 不设 `Connection` 头）并调用 `c.AbortWithStatus(http.StatusInternalServerError)` 仅提交明确 `500` 状态头而不写正文（既杜绝空 200，又避免在失去写截止时间保护时为补写 JSON 正文产生无界阻塞写）；首帧已提交后仍保持既有中止逻辑（不改状态、不补错误帧、不发 `[DONE]`）。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamPreCommitSetWriteDeadlineErrorNeverReturns200` 与 `TestStreamSetWriteDeadlineFailureFailsClosed`。

### B1-05 · P2 · Worker GenerateStream emit 缺少载荷完整性防线且未防御执行器吞错

**状态**　已在单测中实际复现、修复并完成验收（`a26ad02`）。

**触发与复现**　在 `d818511` 上不修改生产代码运行 `TestGenerateStreamEmitProtocolGuardsAndSwallowedError`（6 组子用例）：执行器发出 `nil payload`、`nil delta`、`nil final`、空白 `finish_reason` 均被 `emit` 放行并使客户端收到 `OK`；执行器在 `final` 后继续发帧或 `stream.Send` 在 `final` 帧失败后故意吞掉 `emit` 返回值并返回 `nil` 时，旧实现分别向客户端返回正常 `io.EOF` 与 `OK`（因旧逻辑在 `stream.Send` 前即置 `finalSent=true` 且未持久化 `emit` 错误）。

**根因**　[GenerateStream](../internal/grpcserver/server.go) 的 `emit` 仅检查 `chunk == nil` 与 `finalSent`，既未校验 `Payload` / `Delta` / `Final` / `FinishReason` 的最小合法性，又在 `stream.Send` 成功前提前置位 `finalSent`，且未记录 `emit` 返回过的错误，导致有缺陷的执行器吞错返回 `nil` 时以正常 EOF 掩盖故障。

**修复与回归**　`a26ad02` 在 [server.go](../internal/grpcserver/server.go) 新增 `validateWorkerStreamChunk` 对 `nil payload`、`nil delta`、`nil final`、空白 `finish_reason` 及 `final` 后发帧前置拦截；仅在 `stream.Send` 成功后才置 `finalSent = true`；引入 `emitErr` 持久记录首个校验/取消/发送错误，后续误调用立即短路并在 `GenerateStream` 返回 `nil` 时兜底映射为错误，同时在 [executor.go](../internal/worker/executor.go) 明确 `StreamEmitter` 接口契约（与 Gateway 侧独立校验互为纵深防御）。回归用例见 [stream_test.go](../internal/grpcserver/stream_test.go) 的 `TestGenerateStreamEmitProtocolGuardsAndSwallowedError`。

### B1-04 · P2 · SetWriteDeadline 失败时静默降级为无写超时保护

**状态**　已在单测中实际复现、修复并完成验收（`d818511`）。

**触发与复现**　在 `a68ebbe` 上不修改生产代码运行 `TestStreamSetWriteDeadlineFailureFailsClosed`：1）底层为不支持 `SetWriteDeadline` 的原生 `httptest.ResponseRecorder` 时，SSE 链路静默忽略 `http.ErrNotSupported` 并返回 HTTP 200；2）底层 `SetWriteDeadline` 在首帧前返回真实错误时，旧逻辑仅记 Warn 并继续执行 4 次 `Write` 写出完整流与 `[DONE]`；3）首帧后 `SetWriteDeadline` 返回错误时，仍继续写出第二帧与 `[DONE]`。

**根因**　[writeFrameWithDeadline](../internal/gateway/stream.go) 对 `http.ErrNotSupported` 直接忽略、对其他错误仅打印 Warn，未采用 fail-closed 策略，一旦代理或自定义中间层破坏 `Unwrap()` 链或套接字异常，生产路径将静默失去慢客户端写超时保护。

**修复与回归**　`d818511` 在 [stream.go](../internal/gateway/stream.go) 将 `SetWriteDeadline` 改为严格 fail-closed：返回 `http.ErrNotSupported` 时映射为 `errWriteDeadlineUnsupported`（首帧前返回 500 JSON `sse_write_deadline_unsupported`，已提交后立即取消上游 RPC 并中止流）；返回其他真实错误时标记 `writeFailed=true` 立即取消上游 RPC，不再继续 `Write`。单测通过模拟 `net/http.response` 能力契约的 `deadlineResponseRecorder` 运行常规场景，不以放松生产路径保护换取测试便利。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamSetWriteDeadlineFailureFailsClosed`。

### B1-03 · P1 · SSE 写入前请求总预算耗尽被误判为下游套接字写失败

**状态**　已在可控时钟单测中实际复现、修复并完成验收（`a68ebbe`）。

**触发与复现**　在 `b4acf13` 上不修改生产代码，通过注入可控时钟 `RouterConfig.Now` 运行 `TestStreamPreWriteDeadlineExhaustionErrorBoundaries`：1）首次 `Recv` 返回合法 delta 但写前总预算已耗尽（以及零 delta 仅 final 场景）时，返回空 HTTP 200 而非 504 JSON；2）已提交首帧后，后续 delta、`finish_reason`、`usage` 或 `[DONE]` 写入前预算耗尽时，未发出 SSE `request_timeout` 错误帧；3）客户端在写前已取消时仍向响应体写入。

**根因**　[sseStreamWriter.writeFrame](../internal/gateway/stream.go) 在 `!now.Before(writeDeadline)` 尚未尝试任何套接字写入时就将 `writeFailed` 置为 `true` 并返回 `context.DeadlineExceeded`，调用方随即将所有写错误统一当作“下游已损坏”直接返回，既吞掉了首帧前的 504 JSON，也阻断了首帧后的有界 SSE `request_timeout` 错误帧。

**修复与回归**　`a68ebbe` 在 [router.go](../internal/gateway/router.go) 为 `RouterConfig` 增加可选时钟 `Now`（默认 `time.Now`），并在 [stream.go](../internal/gateway/stream.go) 引入 `errStreamBudgetExhausted` 与统一 `handleWriteError` 明确区分写入前总预算耗尽、HTTP 客户端主动取消与真实套接字 `Write/Flush` 失败：前者不污染 `writeFailed`，复用 `failStream` 在首帧前返回 504 JSON、首帧后经 `writeErrorFrame` 有界短宽限写出 SSE `request_timeout` 错误（绝不补发 `[DONE]`），真实写失败则仍立即取消 RPC 且不向损坏连接补写。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamPreWriteDeadlineExhaustionErrorBoundaries`（全可控时钟、零 `time.Sleep`）。

### B1-02 · P1 · Gin v1.13 包装导致 http.ResponseController.Flush 吞掉底层 FlushError

**状态**　已在源码核验与真实 Gin 包装单测中实际复现、修复并完成验收（`b4acf13`）。

**触发与复现**　核验 Go 1.27.5 标准库 `net/http/responsecontroller.go` 与 Gin v1.13.0 `response_writer.go`，并在 `b5744b4` 上运行 `TestStreamFlushErrorPropagatesThroughGinWrapper`（底层 Writer `Write` 成功、`FlushError()` 返回指定网络错误、经真实 Gin 包装执行 delta / `finish_reason` / `[DONE]` 三阶段）：三组子用例均失败，Gin 的 `Flush()` 被命中 3–4 次且 `FlushError()` 从未被调用，网关将失败流当作正常 200 SSE 完成并输出 `[DONE]`。

**根因**　Go 1.27.5 `ResponseController.Flush()` 按 `FlushError() error` → `http.Flusher` → `Unwrap() http.ResponseWriter` 顺序探测。Gin `responseWriter` 实现了无返回值的 `http.Flusher`（`Flush()`）但未实现 `FlushError()`，导致 `ResponseController.Flush()` 在第二步短路返回 `nil`，完全绕过底层的 `net/http` `FlushError()`。

**修复与回归**　`b4acf13` 在 [stream.go](../internal/gateway/stream.go) 新增 `flushResponseWriter`，保持响应头与 `Write` 仍经 Gin `c.Writer`（维持 Gin 的 `Written`/`Status`/响应头状态一致，并在未写头前先调用 `WriteHeaderNow()`），随后显式沿 `Unwrap() http.ResponseWriter` 链优先查找并调用底层 `FlushError() error`，仅当整条链均无 `FlushError()` 时才退回 `http.Flusher`。一旦 Flush 返回错误，立即标记 `writeFailed=true`、取消上游 RPC、停止后续 `Recv`、禁止补发 `[DONE]` 并归还 `HandlerLimiter` 名额。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamFlushErrorPropagatesThroughGinWrapper`。

### B1-01 · P1 · 已提交 SSE 流在请求总超时后无法写出尾错误帧与 chunked 终止块

**状态**　已在真实 TCP 回归测试中实际复现、修复并完成验收（`5c38b51`）。

**触发与复现**　在 `06ad221` 上以真实 TCP HTTP Server 启动 Gateway（`RequestTimeout=200ms`、`StreamWriteTimeout=5s`），上游流发出首帧提交 HTTP 200 SSE 后阻塞至总超时到期。客户端调用 `io.ReadAll(resp.Body)` 未收到 `data: {"error":{"code":"request_timeout",...}}`，反而因 TCP 连接被中途截断收到 `unexpected EOF`。

**根因**　1）`failStream` 复用普通数据帧的 `writeFrame` 写出最后一条 SSE error 事件，而此时 `effectiveDeadline` 已经过去，`!now.Before(writeDeadline)` 立即返回 `context.DeadlineExceeded` 并把 `writeFailed` 置为 `true`；2）同时由于首帧写入时施加在 `net.Conn` 上的 `SetWriteDeadline` 已过期且未在 `finishRequest` 前更新或清除，Go `net/http` 无法向套接字写出 HTTP/1.1 chunked 终止块 `0\r\n\r\n`，导致客户端读到 `unexpected EOF`。

**修复与回归**　`5c38b51` 在 [stream.go](../internal/gateway/stream.go) 中为已提交且下游尚未写失败的终端错误帧拆分 `writeErrorFrame`，使用严格有界的短宽限 `min(StreamWriteTimeout, 500ms)` 刷出 `data: {"error":...}\n\n`（绝不补发 `[DONE]`）；写成功后由 `clearWriteDeadlineOnCleanExit` 清除连接写截止时间使 `net/http` 正常完成 chunked 结尾，若下游已断连或慢读阻塞则仍在短宽限内有界失败退出。回归用例见 [stream_tcp_test.go](../internal/gateway/stream_tcp_test.go) 的 `TestStreamRealTCPDeadlineExceededAfterCommitEmitsSSEError`（已 10 轮 `-race` 验证）。

## A4 · Gateway 接入与端到端约束

### A4-06 · P1 · 未读请求体在提前拒绝路径阻塞响应与服务端连接收尾

**状态**　已实际运行期复现、修复并完成验收（`d5fd57d`）。

**触发与复现**　在 `c156f28` 上以真实 TCP HTTP Server 启动项目 Gin Router，客户端发送完整 HTTP/1.1 请求头（小 `Content-Length: 64` 或 `Transfer-Encoding: chunked`）与部分正文后保持连接打开：401（错误/缺失 Bearer）、入口 429（`MaxHandlers=1` 且请求 1 占用执行器）、404（未知 POST 路径）与 405（`PUT /v1/chat/completions`）共 7 组用例在 400ms 内均未收到任何响应字节（`i/o timeout`）。

**根因（两层 `net/http` 机制）**　1）Go 1.27.5 标准库 `net/http/server.go` 的 `chunkWriter.writeHeader`（第 1456–1477 行）在未设置 `Connection: close` 且存在未读请求体（`<= 256 KiB` 或 `chunked`）时，会在**刷出响应头之前**调用 `w.reqBody.Close()` 尝试排空最多 256 KiB 正文以决定 Keep-Alive 复用，导致客户端迟迟收不到 401/429 响应；2）更隐蔽的是，即使设置了 `Connection: close` 使客户端立即收到响应，`finishRequest()`（第 1741 行）仍会无条件调用 `w.reqBody.Close()`，而在 `net/http/transfer.go`（第 1019–1039 行）中对 `<= 256 KiB` 或 `chunked` 请求体仍会执行 `io.CopyN(io.Discard, ..., 256KiB+1)`，若不立即过期读方向截止时间，服务端连接协程仍会卡死在 `finishRequest` 中无法回收。

**修复与连接复用取舍**　`d5fd57d` 在 [router.go](../internal/gateway/router.go) 新增 `closeHTTP1Conn` 与 `closeHTTP1ConnIfUnreadBody`，统一接入 401、入口 429、404 `NoRoute`、405 `NoMethod`、`SafeRecovery` 500 及 `chatCompletionsHandler` 提前超时/413/断连路径：仅对 `ProtoMajor < 2`（严禁向 HTTP/2 写入连接级 `Connection` 头）且携带未消费请求体（`ContentLength != 0 || len(TransferEncoding) > 0`）的提前拒绝设置 `Connection: close` 并调用 `http.ResponseController.SetReadDeadline(time.Now())`。前者跳过写头前排空使客户端立即收到错误响应，后者使 `finishRequest` 内的 `body.Close()` 立即返回 `os.ErrDeadlineExceeded`，随后由 Go 标准库有界的 `closeWriteAndWait`（默认 500ms `rstAvoidanceDelay`）发送 TCP FIN 并关闭底层连接、退出服务协程。无请求体请求与已读完正文的正常业务请求完全保留 Keep-Alive 复用。

**回归与剩余边界**　[early_reject_test.go](../internal/gateway/early_reject_test.go) 覆盖 401（Content-Length/Chunked）、入口 429（Content-Length/Chunked，不阻塞于在途请求 1 且不改写其名额）、404/405 未读正文、服务端 `trackedConn.Close()` 有界收尾（实测约 `0.50s`）、3 次连续正常请求复用单一 TCP 连接（`Accept == 1`）以及 HTTP/2 无 `Connection` 头验证。剩余边界：单条 HTTP/1.1 提前关闭连接在 Go `net/http` 中仍受标准库 `rstAvoidanceDelay`（500ms）约束，用于防止客户端未读完 401/429 即收到 TCP RST。

### A4-01 · P1 · 慢速请求体未受端到端总超时预算约束（含 net/http 读超时取消陷阱）

**状态**　已实际运行期复现、修复并完成验收（`814646f`）。

**触发与复现**　在 `f0e462e` 上以真实 TCP HTTP Server 启动 Gateway（`MaxHandlers=1`、`RequestTimeout=150ms`），发送完整请求头（`Content-Length: 120`）与前 18 字节正文后保持连接打开。旧实现仅配置 `ReadHeaderTimeout`，`io.ReadAll(body)` 阻塞超过 1 秒仍未返回，`HandlerLimiter.Active()` 持续停留在 `1`，慢客户端可长期占满入口名额。

**根因与隐藏陷阱**　1）`entryDeadline` 原先仅在 `DecodeAndConvertRequest` 之后创建 `rpcCtx` 时生效，未约束请求体读取阶段；2）接入 `http.ResponseController.SetReadDeadline` 期间进一步实测发现：Go 标准库 `net/http` 的 `connReader.handleReadError` 在读超时触发 `os.ErrDeadlineExceeded` 时会同步调用 `cr.conn.cancelCtx()` 使 `reqCtx.Err()` 变为 `context.Canceled`，若先判取消再判 504 会吞掉 504 响应；3）声明超限 `Content-Length` 提前返回 413 或读超时返回 504 时若不设 `Connection: close`，`net/http` 的 `finishRequest` 会尝试排空未读请求体（最多 256 KiB）从而再次被慢客户端阻塞。

**修复与回归**　`814646f` 在 [chatCompletionsHandler](../internal/gateway/router.go) 中先计算 `effectiveDeadline = min(entryDeadline, reqCtx.Deadline)`，借助 Gin v1.13 `ResponseWriter.Unwrap()` 通过 `http.ResponseController.SetReadDeadline(effectiveDeadline)` 直接约束底层套接字读截止时间，读完后立即 `SetReadDeadline(time.Time{})` 避免污染 Keep-Alive 复用连接及 RPC 期间的后台断连检测；优先判断 504/413 并设置 `Connection: close`，再把同一 `effectiveDeadline` 传入 `rpcCtx`。[慢请求体测试](../internal/gateway/slow_body_test.go) 覆盖 `TestRouterSlowRequestBodyBoundedByRequestTimeout`（含后续 Keep-Alive 连续请求）、`TestRouterSlowChunkedBodyTimeout`、`TestRouterSlowBodyClientDisconnectCancelsAndReleasesSlot`、`TestRouterOversizedContentLengthStalledBodyReturns413Promptly` 及 `TestRouterBodyReadDurationDeductedFromRPCDeadline`。

**遗留限制**　`httptest.ResponseRecorder` 无底层 `net.Conn`（返回 `http.ErrNotSupported`），慢请求体超时必须依赖真实 TCP 测试验证；请求头阶段仍由 `httpserver.DefaultReadHeaderTimeout`（5s）独立约束。

### A4-02 · P1 · 非法原始 UTF-8 与未配对 JSON 代理项被静默替换为 U+FFFD

**状态**　已实际运行期复现、修复并完成验收（`3e49891`）。

**触发与复现**　在 `f0e462e` 上运行 `TestDecodeAndConvertRequestUTF8AndSurrogates`：包含原始 `0xFF 0xFE`、截断三字节中文（`0xE4 0xB8`）、过长编码（`0xC0 0xAF`）以及未配对 JSON 转义代理项（`\uD800`、`\uDC00`、`\uDC00\uD83D`、`\uD83D\u0041`）的请求均被 `encoding/json` 静默替换成 `U+FFFD`（``），甚至穿透至 Worker 返回 HTTP 200。

**根因**　Go 标准库 `encoding/json` 为容错会将非法原始 UTF-8 字节与孤立 UTF-16 代理转义静默替换为 `U+FFFD`，违背 SPEC 的 UTF-8 原文保真契约。

**修复与回归**　`3e49891` 在 [DecodeAndConvertRequest](../internal/gateway/dto.go) 读取完 1 MiB 受限请求体后（确保超限非法请求仍优先返回 413）、JSON 解码前，先执行 `utf8.Valid(rawBody)`，再通过 `O(N)` 轻量词法扫描 `hasLoneJSONSurrogate` 拒绝字符串内未配对的 `\uD800–\uDFFF` 代理转义，同时完整保留合法原始/转义 `U+FFFD`、合法代理对（如 `\uD83D\uDE80`）及字面双反斜杠 `\\uD800`。回归见 [dto_test.go](../internal/gateway/dto_test.go) 的 `TestDecodeAndConvertRequestUTF8AndSurrogates`。

**遗留限制**　仅覆盖入站 HTTP 请求体；B2 接入外部远程兼容 HTTP 模型时需另行核验上游 JSON 响应编码边界。

### A4-03 · P2 · 共享 Worker ClientConn 关闭所有权分散

**状态**　静态审查确认、重构并完成验收（`03b622d`，非运行期故障）。

**根因与修复**　原 `run()` 挂有 `defer workerClient.Close()` 且 `serveGateway()` 末尾再次调用 `Close()`，虽有 `sync.Once` 兜底但所有权不唯一。`03b622d` 将创建与唯一 `defer Close()` 收归 [runWithDeps](../cmd/gateway/main.go)，`serveGateway` 仅借用只读 `gateway.UnaryWorkerClient`。回归测试见 [cmd/gateway/main_test.go](../cmd/gateway/main_test.go) 的 `TestRunWithDepsDrainsInFlightThenClosesWorkerClientExactlyOnce`、`TestRunWithDepsClosesWorkerClientOnceOnListenFailure` 与 `TestRunWithDepsSingleRequestCancelDoesNotCloseSharedClient`。

### A4-04 · P2 · Gin 默认尾斜杠重定向绕过全局 RequestID 与错误信封

**状态**　已实际运行期复现、修复并完成验收（`8ac2dc9`）。

**触发与修复**　在 `f0e462e` 上关闭客户端自动跟随重定向后实测：`POST /v1/chat/completions/` 返回 307、`GET /healthz/` 返回 301 HTML 且绕开 `X-Request-ID`，`GET /v1/chat/completions` 返回 404 而非 405。`8ac2dc9` 在 [NewRouter](../internal/gateway/router.go) 中关闭 `RedirectTrailingSlash` 与 `RedirectFixedPath`，开启 `HandleMethodNotAllowed` 并注册统一 `NoMethod`（405 JSON + `X-Request-ID`）。回归见 `TestRouterNoAutoRedirectAndUniformRouteErrors`。

### A4-05 · P2 · 重复 Authorization Header 仅检查首个值

**状态**　已实际运行期复现、修复并完成验收（`8ac2dc9`）。

**触发与修复**　在 `f0e462e` 上发送两个相同有效 Bearer、有效+无效 Bearer 或有效+空 `Authorization` Header 时，旧实现 `c.GetHeader("Authorization")` 仅读首值导致放行返回 200 并调用 Worker RPC。`8ac2dc9` 在 [staticBearerAuthMiddleware](../internal/gateway/router.go) 中要求 `len(c.Request.Header.Values("Authorization")) == 1`，并在 `extractBearerToken` 与启动校验 [validateAPIKey](../internal/config/validate.go) 中统一拒绝逗号拼接凭据。回归见 `TestRouterDuplicateAndAmbiguousAuthorizationHeaders`。

## A3 · Worker 准入与停机

### A3-04 · P1 · gRPC 先退出时，管理 HTTP 的排空预算被缩短

**状态**　已实际复现并修复（`fix(worker): [A3] 保证双服务共享完整的优雅停机预算`），待 GPT 复审。

**触发与复现**　在 `9597427` 上不修改生产代码，以 `ShutdownTimeout=600ms`、`forceReclaimTimeout=50ms`、gRPC 空闲且管理 HTTP 持有阻塞请求运行 `TestServeDualSharedGracefulBudget`；实测约 `0.06s` 即因 `forceCtx` 到期提前取消 HTTP Handler 并触发 `Close`，稳定复现缺陷。

**根因**　[serveDualWithConfig](../cmd/worker/main.go) 原先在 `select` 等待 `grpcGracefulDone` 返回后即立即进入 `if forceCtx == nil`，创建时长为 `forceReclaimTimeout` 的强制回收上下文并用其等待 `httpShutdownErrCh`，使已完成的一端缩短了另一端的正常优雅排空预算。

**修复与回归**　重构为显式两阶段协调：阶段 A（`gracefulLoop`）让管理 HTTP `Shutdown` 与 gRPC `GracefulStop` 并发共享同一个 `shutdownCtx`，任一端先完成只标记自身就绪而不缩短另一端预算；仅当两端均完成或 `shutdownCtx` 真正到期后，才进入有界的阶段 B（`forceCtx`，时长 `forceReclaimTimeout`）执行强停与协程回收。[Worker 停机测试](../cmd/worker/main_test.go) 新增 `TestServeDualSharedGracefulBudget`，覆盖 gRPC 先结束保 HTTP 完整预算（返回 200、协调器返回 `nil`、双端口重绑）、HTTP 先结束保 gRPC 完整预算对称场景，以及 HTTP 真超时强关有界退出，并保留全部既有强停与不合作执行器回归测试。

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

**A3 证据范围**　A3-04 已在未改生产代码前通过真实运行测试复现；修复后执行 `cmd/worker` 20 轮 `-race`、`internal/grpcserver` 20 轮 `-race`、`tests/integration` 10 轮及全量 `make check`（含 `-race`）。A3-01～A3-03 修复前新增测试为接口缺失导致的编译失败，不作为旧版运行期复现记录，其修复后行为由对应回归测试验证。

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
