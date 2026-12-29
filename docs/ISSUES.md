# InferGate 开发问题记录

按任务编号检索。优先记录会改变请求结果、影响资源回收或造成测试误判的问题。行为以 [SPEC](SPEC.md) 为准，进度见 [ROADMAP](ROADMAP.md)。历史记录中的提交号指向引入防护或修复的版本。

## 待处理

暂无。

## B1 · 流式推理与 SSE 背压

### B1-06 · P1 · 首帧前 SetWriteDeadline 返回普通错误导致 Gin 默认提交空 HTTP 200

**状态**　已在真实 Gin Engine 包装单测中实际复现并修复（`7e0e3c6`），待 GPT 复审。

**触发与复现**　在 `8feae8f` 上不修改生产代码，运行 `TestStreamSetWriteDeadlineFailureFailsClosed`（补充状态码断言后）及 `TestStreamPreCommitSetWriteDeadlineErrorNeverReturns200`（覆盖 HTTP/1.1 首帧 delta、零 delta 仅 `final+EOF` 与 HTTP/2 三种场景，底层 Writer 可记录 `WriteHeader` 且 `SetWriteDeadline` 返回非 `http.ErrNotSupported` 普通错误）：4 组首帧前用例均实测提交 `status = 200` 空正文响应。

**根因**　Gin v1.13.0 `handleHTTPRequest`（`gin.go:825`）在业务 Handler 返回后会执行 `c.writermem.WriteHeaderNow()`，而 `responseWriter.reset` 将默认状态初始化为 `http.StatusOK`（200）。旧实现 [writeFrameWithDeadline](../internal/gateway/stream.go) 与 `handleWriteError` 仅对 `http.ErrNotSupported` 走 `failStream` 返回 500，对 `SetWriteDeadline` 返回的普通错误仅取消 RPC 并直接返回，未在首帧前设置非成功状态码，导致 Gin 补交空 HTTP 200。

**修复与回归**　`7e0e3c6` 在 [stream.go](../internal/gateway/stream.go) 引入 `writeDeadlineError` 区分 `SetWriteDeadline` 普通错误与能力不支持、预算耗尽、客户端取消及实际 `Write/Flush` 失败：首帧前发生时取消上游 RPC、对 HTTP/1.x 设置 `Connection: close`（HTTP/2 遵守 RFC 9113 不设 `Connection` 头）并调用 `c.AbortWithStatus(http.StatusInternalServerError)` 仅提交明确 `500` 状态头而不写正文（既杜绝空 200，又避免在失去写截止时间保护时为补写 JSON 正文产生无界阻塞写）；首帧已提交后仍保持既有中止逻辑（不改状态、不补错误帧、不发 `[DONE]`）。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamPreCommitSetWriteDeadlineErrorNeverReturns200` 与 `TestStreamSetWriteDeadlineFailureFailsClosed`。

### B1-05 · P2 · Worker GenerateStream emit 缺少载荷完整性防线且未防御执行器吞错

**状态**　已在单测中实际复现并修复（`a26ad02`），待 GPT 复审。

**触发与复现**　在 `d818511` 上不修改生产代码运行 `TestGenerateStreamEmitProtocolGuardsAndSwallowedError`（6 组子用例）：执行器发出 `nil payload`、`nil delta`、`nil final`、空白 `finish_reason` 均被 `emit` 放行并使客户端收到 `OK`；执行器在 `final` 后继续发帧或 `stream.Send` 在 `final` 帧失败后故意吞掉 `emit` 返回值并返回 `nil` 时，旧实现分别向客户端返回正常 `io.EOF` 与 `OK`（因旧逻辑在 `stream.Send` 前即置 `finalSent=true` 且未持久化 `emit` 错误）。

**根因**　[GenerateStream](../internal/grpcserver/server.go) 的 `emit` 仅检查 `chunk == nil` 与 `finalSent`，既未校验 `Payload` / `Delta` / `Final` / `FinishReason` 的最小合法性，又在 `stream.Send` 成功前提前置位 `finalSent`，且未记录 `emit` 返回过的错误，导致有缺陷的执行器吞错返回 `nil` 时以正常 EOF 掩盖故障。

**修复与回归**　`a26ad02` 在 [server.go](../internal/grpcserver/server.go) 新增 `validateWorkerStreamChunk` 对 `nil payload`、`nil delta`、`nil final`、空白 `finish_reason` 及 `final` 后发帧前置拦截；仅在 `stream.Send` 成功后才置 `finalSent = true`；引入 `emitErr` 持久记录首个校验/取消/发送错误，后续误调用立即短路并在 `GenerateStream` 返回 `nil` 时兜底映射为错误，同时在 [executor.go](../internal/worker/executor.go) 明确 `StreamEmitter` 接口契约（与 Gateway 侧独立校验互为纵深防御）。回归用例见 [stream_test.go](../internal/grpcserver/stream_test.go) 的 `TestGenerateStreamEmitProtocolGuardsAndSwallowedError`。

### B1-04 · P2 · SetWriteDeadline 失败时静默降级为无写超时保护

**状态**　已在单测中实际复现并修复（`d818511`），待 GPT 复审。

**触发与复现**　在 `a68ebbe` 上不修改生产代码运行 `TestStreamSetWriteDeadlineFailureFailsClosed`：1）底层为不支持 `SetWriteDeadline` 的原生 `httptest.ResponseRecorder` 时，SSE 链路静默忽略 `http.ErrNotSupported` 并返回 HTTP 200；2）底层 `SetWriteDeadline` 在首帧前返回真实错误时，旧逻辑仅记 Warn 并继续执行 4 次 `Write` 写出完整流与 `[DONE]`；3）首帧后 `SetWriteDeadline` 返回错误时，仍继续写出第二帧与 `[DONE]`。

**根因**　[writeFrameWithDeadline](../internal/gateway/stream.go) 对 `http.ErrNotSupported` 直接忽略、对其他错误仅打印 Warn，未采用 fail-closed 策略，一旦代理或自定义中间层破坏 `Unwrap()` 链或套接字异常，生产路径将静默失去慢客户端写超时保护。

**修复与回归**　`d818511` 在 [stream.go](../internal/gateway/stream.go) 将 `SetWriteDeadline` 改为严格 fail-closed：返回 `http.ErrNotSupported` 时映射为 `errWriteDeadlineUnsupported`（首帧前返回 500 JSON `sse_write_deadline_unsupported`，已提交后立即取消上游 RPC 并中止流）；返回其他真实错误时标记 `writeFailed=true` 立即取消上游 RPC，不再继续 `Write`。单测通过模拟 `net/http.response` 能力契约的 `deadlineResponseRecorder` 运行常规场景，不以放松生产路径保护换取测试便利。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamSetWriteDeadlineFailureFailsClosed`。

### B1-03 · P1 · SSE 写入前请求总预算耗尽被误判为下游套接字写失败

**状态**　已在可控时钟单测中实际复现并修复（`a68ebbe`），待 GPT 复审。

**触发与复现**　在 `b4acf13` 上不修改生产代码，通过注入可控时钟 `RouterConfig.Now` 运行 `TestStreamPreWriteDeadlineExhaustionErrorBoundaries`：1）首次 `Recv` 返回合法 delta 但写前总预算已耗尽（以及零 delta 仅 final 场景）时，返回空 HTTP 200 而非 504 JSON；2）已提交首帧后，后续 delta、`finish_reason`、`usage` 或 `[DONE]` 写入前预算耗尽时，未发出 SSE `request_timeout` 错误帧；3）客户端在写前已取消时仍向响应体写入。

**根因**　[sseStreamWriter.writeFrame](../internal/gateway/stream.go) 在 `!now.Before(writeDeadline)` 尚未尝试任何套接字写入时就将 `writeFailed` 置为 `true` 并返回 `context.DeadlineExceeded`，调用方随即将所有写错误统一当作“下游已损坏”直接返回，既吞掉了首帧前的 504 JSON，也阻断了首帧后的有界 SSE `request_timeout` 错误帧。

**修复与回归**　`a68ebbe` 在 [router.go](../internal/gateway/router.go) 为 `RouterConfig` 增加可选时钟 `Now`（默认 `time.Now`），并在 [stream.go](../internal/gateway/stream.go) 引入 `errStreamBudgetExhausted` 与统一 `handleWriteError` 明确区分写入前总预算耗尽、HTTP 客户端主动取消与真实套接字 `Write/Flush` 失败：前者不污染 `writeFailed`，复用 `failStream` 在首帧前返回 504 JSON、首帧后经 `writeErrorFrame` 有界短宽限写出 SSE `request_timeout` 错误（绝不补发 `[DONE]`），真实写失败则仍立即取消 RPC 且不向损坏连接补写。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamPreWriteDeadlineExhaustionErrorBoundaries`（全可控时钟、零 `time.Sleep`）。

### B1-02 · P1 · Gin v1.13 包装导致 http.ResponseController.Flush 吞掉底层 FlushError

**状态**　已在源码核验与真实 Gin 包装单测中实际复现并修复（`b4acf13`），待 GPT 复审。

**触发与复现**　核验 Go 1.27.5 标准库 `net/http/responsecontroller.go` 与 Gin v1.13.0 `response_writer.go`，并在 `b5744b4` 上运行 `TestStreamFlushErrorPropagatesThroughGinWrapper`（底层 Writer `Write` 成功、`FlushError()` 返回指定网络错误、经真实 Gin 包装执行 delta / `finish_reason` / `[DONE]` 三阶段）：三组子用例均失败，Gin 的 `Flush()` 被命中 3–4 次且 `FlushError()` 从未被调用，网关将失败流当作正常 200 SSE 完成并输出 `[DONE]`。

**根因**　Go 1.27.5 `ResponseController.Flush()` 按 `FlushError() error` → `http.Flusher` → `Unwrap() http.ResponseWriter` 顺序探测。Gin `responseWriter` 实现了无返回值的 `http.Flusher`（`Flush()`）但未实现 `FlushError()`，导致 `ResponseController.Flush()` 在第二步短路返回 `nil`，完全绕过底层的 `net/http` `FlushError()`。

**修复与回归**　`b4acf13` 在 [stream.go](../internal/gateway/stream.go) 新增 `flushResponseWriter`，保持响应头与 `Write` 仍经 Gin `c.Writer`（维持 Gin 的 `Written`/`Status`/响应头状态一致，并在未写头前先调用 `WriteHeaderNow()`），随后显式沿 `Unwrap() http.ResponseWriter` 链优先查找并调用底层 `FlushError() error`，仅当整条链均无 `FlushError()` 时才退回 `http.Flusher`。一旦 Flush 返回错误，立即标记 `writeFailed=true`、取消上游 RPC、停止后续 `Recv`、禁止补发 `[DONE]` 并归还 `HandlerLimiter` 名额。回归用例见 [stream_test.go](../internal/gateway/stream_test.go) 的 `TestStreamFlushErrorPropagatesThroughGinWrapper`。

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
