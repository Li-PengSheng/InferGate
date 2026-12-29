# InferGate 开发问题记录

按任务编号检索。优先记录会改变请求结果、影响资源回收或造成测试误判的问题。行为以 [SPEC](SPEC.md) 为准，进度见 [ROADMAP](ROADMAP.md)。历史记录中的提交号指向引入防护或修复的版本。

## 待处理

暂无。

## B1 · 流式推理与 SSE 背压

### B1-01 · P1 · 已提交 SSE 流在请求总超时后无法写出尾错误帧与 chunked 终止块

**状态**　已在真实 TCP 回归测试中实际复现并修复（`5c38b51`），待 GPT 审查。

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
