package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/status"
)

const (
	// DefaultStreamWriteTimeout 是 SSE 单次下游写与 Flush 的默认等待上限（B1 工程初值，非压测结论）。
	// 实际生效写截止时间始终取 min(now+StreamWriteTimeout, effectiveDeadline)，不依赖短全局 WriteTimeout。
	DefaultStreamWriteTimeout = 5 * time.Second

	// DefaultMaxSSEEventBytes 是单个 SSE 事件（含 "data: " 前缀与 "\n\n" 分隔符）的默认最大字节数（64 KiB，B1 工程初值）。
	DefaultMaxSSEEventBytes = 64 << 10

	// sseErrorWriteGrace 是已提交 SSE 流在请求总超时后写回最后一条 error 事件的短有界宽限时长。
	// 若复用已过期的 effectiveDeadline，超时错误事件本身永远无法刷出，还会导致 net/http 无法写出
	// HTTP/1.1 chunked 终止块（0\r\n\r\n），使客户端看到 unexpected EOF 而非结构化 SSE error。
	sseErrorWriteGrace = 500 * time.Millisecond
)

var (
	sseDoneFrame = []byte("data: [DONE]\n\n")

	// errStreamBudgetExhausted 标识在真正执行底层套接字写入之前，请求端到端总截止时间已耗尽。
	// 它与真实下游 Write/Flush 失败严格区分：
	//   - 预算耗尽不意味着底层连接已损坏：未提交首帧时必须返回 504 JSON，
	//     已提交且下游仍可写时应通过有界短宽限写出 SSE request_timeout error（绝不发 [DONE]）；
	//   - 真实 Write/Flush 失败则标记 writeFailed=true，不再向已损坏连接写错误帧。
	errStreamBudgetExhausted = errors.New("stream request deadline exceeded before write")

	// errWriteDeadlineUnsupported 标识底层 ResponseWriter 不支持 SetWriteDeadline，
	// 无法保证慢客户端写超时保护；生产路径按 fail-closed 处理，严禁静默降级为无界写入。
	errWriteDeadlineUnsupported = errors.New("streaming response writer does not support write deadline")
)

// writeDeadlineError 包装 SetWriteDeadline 返回的非 http.ErrNotSupported 错误（如底层连接异常或中间层拒绝设置）。
// 与能力不支持（errWriteDeadlineUnsupported）及实际 Write/Flush 失败区分：
//   - 首帧前发生时不能直接返回（否则 Gin handleHTTPRequest 会执行默认 WriteHeaderNow() 提交空 HTTP 200），
//     也不能在失去写截止时间保护时强行写 JSON 正文引发无界阻塞；
//     应仅提交明确 500 状态头（HTTP/1.x 附 Connection: close）且不写正文。
//   - 首帧已提交后发生时立即取消上游 RPC 并中止流，不补写错误帧，不发 [DONE]。
type writeDeadlineError struct {
	err error
}

func (e *writeDeadlineError) Error() string {
	return fmt.Sprintf("set sse write deadline: %v", e.err)
}

func (e *writeDeadlineError) Unwrap() error {
	return e.err
}

// GenerateChunkStream 抽象单次 Worker GenerateStream 服务端流的顺序读取句柄。
// 与具体 grpc.ServerStreamingClient 解耦，使单元测试可构造任意协议异常帧序列；
// 流的取消与底层 HTTP/2 资源释放由创建该流时传入的 rpcCtx cancel 函数负责。
type GenerateChunkStream interface {
	Recv() (*inferencev1.GenerateChunk, error)
}

// StreamWorkerClient 抽象面向单个 Worker 的流式推理 RPC 能力。
// 保持为独立小接口，使仅测试 Unary 路径的桩无需实现流式方法。
type StreamWorkerClient interface {
	GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error)
}

// StreamChunkResponseDTO 是 OpenAI 兼容的单个 SSE chat.completion.chunk 载荷。
type StreamChunkResponseDTO struct {
	ID      string                    `json:"id"`
	Object  string                    `json:"object"`
	Created int64                     `json:"created"`
	Model   string                    `json:"model"`
	Choices []StreamChoiceResponseDTO `json:"choices"`
	Usage   *UsageResponseDTO         `json:"usage,omitempty"`
}

// StreamChoiceResponseDTO 表示流式增量或终止候选（v1 固定单候选 index=0）。
// FinishReason 使用 *string 且不加 omitempty：增量帧输出 JSON null，终帧输出具体终止原因。
type StreamChoiceResponseDTO struct {
	Index        int                    `json:"index"`
	Delta        StreamDeltaResponseDTO `json:"delta"`
	FinishReason *string                `json:"finish_reason"`
}

// StreamDeltaResponseDTO 表示流式增量字段。
// Role 与 Content 均使用 *string + omitempty：
//   - 指针为 nil（本帧未携带）时省略；
//   - 指针非 nil 且值为 ""（显式空串）时原样输出 ""。
type StreamDeltaResponseDTO struct {
	Role      *string                  `json:"role,omitempty"`
	Content   *string                  `json:"content,omitempty"`
	ToolCalls []StreamToolCallDeltaDTO `json:"tool_calls,omitempty"`
}

// StreamToolCallDeltaDTO 表示按 index 归并的工具调用增量分片。
type StreamToolCallDeltaDTO struct {
	Index    int32                       `json:"index"`
	ID       string                      `json:"id,omitempty"`
	Type     string                      `json:"type,omitempty"`
	Function *StreamFunctionCallDeltaDTO `json:"function,omitempty"`
}

// StreamFunctionCallDeltaDTO 表示工具调用函数名与参数 JSON 片段（允许单帧是不完整的 JSON 片段）。
type StreamFunctionCallDeltaDTO struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

type streamState int

const (
	// streamStateInit：已建流但尚未提交 HTTP 200 SSE 响应头；此阶段任何错误均可返回非 200 JSON。
	streamStateInit streamState = iota
	// streamStateStreaming：已提交 HTTP 200 并至少成功写出一个合法 SSE 增量帧。
	streamStateStreaming
	// streamStateAwaitEOF：已收到唯一合法 FinalChunk 并暂存，正在等待后续 Recv() 返回正常 io.EOF。
	// 严禁在确认正常 EOF 前向客户端发送 finish_reason、usage 或 [DONE]，防止上游尾包出错时发出伪成功终态。
	streamStateAwaitEOF
)

// sseStreamWriter 封装受单次写超时约束的串行 SSE 写入与 Flush 状态。
//
// 为什么不能仅靠 Context 中断阻塞的网络写：
//   - Go net/http 的 ResponseWriter.Write / Flush 阻塞在底层 TCP 套接字发送缓冲区满时，
//     不会主动监听 context.Done()；必须通过 http.ResponseController.SetWriteDeadline 直接在
//     底层 net.Conn 施加写截止时间（同时服从请求总截止时间），使阻塞写有界失败并立即取消上游 RPC。
type sseStreamWriter struct {
	c                 *gin.Context
	reqCtx            context.Context
	rc                *http.ResponseController
	reqID             string
	writeTimeout      time.Duration
	effectiveDeadline time.Time
	nowFn             func() time.Time
	logger            *slog.Logger
	committed         bool
	writeDeadlineSet  bool
	writeFailed       bool
}

func newSSEStreamWriter(
	c *gin.Context,
	reqCtx context.Context,
	reqID string,
	writeTimeout time.Duration,
	effectiveDeadline time.Time,
	nowFn func() time.Time,
	logger *slog.Logger,
) *sseStreamWriter {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &sseStreamWriter{
		c:                 c,
		reqCtx:            reqCtx,
		rc:                http.NewResponseController(c.Writer),
		reqID:             reqID,
		writeTimeout:      writeTimeout,
		effectiveDeadline: effectiveDeadline,
		nowFn:             nowFn,
		logger:            logger,
	}
}

func (w *sseStreamWriter) writeFrame(frame []byte) error {
	if w.reqCtx != nil && errors.Is(w.reqCtx.Err(), context.Canceled) {
		return context.Canceled
	}
	now := w.nowFn()
	if !now.Before(w.effectiveDeadline) {
		// 仅预算耗尽、尚未触发底层写错误，绝不置 writeFailed=true，
		// 交由调用方按首帧前后语义返回 504 JSON 或有界 SSE request_timeout error。
		return errStreamBudgetExhausted
	}
	writeDeadline := now.Add(w.writeTimeout)
	if w.effectiveDeadline.Before(writeDeadline) {
		writeDeadline = w.effectiveDeadline
	}

	return w.writeFrameWithDeadline(frame, writeDeadline)
}

// writeErrorFrame 在已提交 SSE 且下游尚未发生写失败时，用严格有界的短宽限写出最后一条错误事件。
// 这样即使触发失败的原因正是 effectiveDeadline 到期，正常在线的客户端仍能收到结构化 error 帧与合法 chunked 结尾，
// 而慢客户端或已断连套接字仍会在 min(writeTimeout, sseErrorWriteGrace) 内有界退出。
func (w *sseStreamWriter) writeErrorFrame(frame []byte) error {
	grace := w.writeTimeout
	if grace <= 0 || grace > sseErrorWriteGrace {
		grace = sseErrorWriteGrace
	}
	return w.writeFrameWithDeadline(frame, time.Now().Add(grace))
}

func (w *sseStreamWriter) writeFrameWithDeadline(frame []byte, writeDeadline time.Time) error {
	// 在提交响应头与写入帧之前即施加写截止时间，确保响应头刷出与数据块写满发送缓冲时均严格有界。
	// 明确 fail-closed 策略：
	//   - Go 标准库 net/http.Server（经 Gin ResponseWriter.Unwrap()）原生支持 SetWriteDeadline；
	//   - 若某中间层破坏了 Unwrap 链导致返回 http.ErrNotSupported，绝不能静默失去慢客户端保护，
	//     必须拒绝继续写入（未提交首帧时返回 500 JSON，已提交后立即取消上游 RPC 并中止流）；
	//   - 若 SetWriteDeadline 返回真实套接字错误（如连接已关闭），标记 writeFailed 并立即返回，不再继续 Write。
	if err := w.rc.SetWriteDeadline(writeDeadline); err != nil {
		w.writeFailed = true
		if errors.Is(err, http.ErrNotSupported) {
			return errWriteDeadlineUnsupported
		}
		return &writeDeadlineError{err: err}
	}
	w.writeDeadlineSet = true

	if !w.committed {
		w.commitHeaders()
	}

	if _, err := w.c.Writer.Write(frame); err != nil {
		w.writeFailed = true
		return err
	}
	// 注意：不能直接调用 http.NewResponseController(w.c.Writer).Flush()。
	// Go 1.27.5 ResponseController.Flush 的匹配顺序为 FlushError -> http.Flusher -> Unwrap；
	// 而 Gin v1.13 的 responseWriter 实现了 http.Flusher 却未实现 FlushError，导致 rc.Flush()
	// 会在第一层直接命中 Gin 的 Flush() 并返回 nil，从而吞掉底层 net/http.response 的 FlushError()。
	// 此处先经 w.c.Writer.Write 完成响应头提交与字节计数，再沿 Unwrap 链优先调用底层 FlushError()。
	if err := flushResponseWriter(w.c.Writer); err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.writeFailed = true
		return err
	}
	return nil
}

// flushResponseWriter 沿 Unwrap() 包装链优先寻找实现 FlushError() error 的底层写入器
// （如 net/http 的 *http.response），仅当整条包装链均不支持 FlushError 时回退到 http.Flusher。
// 调用方必须先经外层 Gin ResponseWriter 完成 WriteHeaderNow/Write，以保持 Gin 的 Written/Status/Size 一致。
func flushResponseWriter(rw http.ResponseWriter) error {
	var fallbackFlusher http.Flusher
	cur := rw
	for cur != nil {
		if fe, ok := cur.(interface{ FlushError() error }); ok {
			return fe.FlushError()
		}
		if fallbackFlusher == nil {
			if f, ok := cur.(http.Flusher); ok {
				fallbackFlusher = f
			}
		}
		unwrapper, ok := cur.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		next := unwrapper.Unwrap()
		if next == cur {
			break
		}
		cur = next
	}
	if fallbackFlusher != nil {
		fallbackFlusher.Flush()
		return nil
	}
	return http.ErrNotSupported
}

func (w *sseStreamWriter) commitHeaders() {
	h := w.c.Writer.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	// 严禁向 HTTP/2 响应写入连接级 Connection 头（RFC 9113）。
	if w.c.Request != nil && w.c.Request.ProtoMajor < 2 {
		h.Set("Connection", "keep-alive")
	}
	w.c.Status(http.StatusOK)
	w.c.Writer.WriteHeaderNow()
	w.committed = true
}

// clearWriteDeadlineOnCleanExit 仅在整条 SSE 正常交付完成后清除写截止时间，
// 防止残留截止时间污染 Keep-Alive 复用连接上的后续正常请求。
func (w *sseStreamWriter) clearWriteDeadlineOnCleanExit() {
	if w.writeDeadlineSet && !w.writeFailed {
		_ = w.rc.SetWriteDeadline(time.Time{})
	}
}

// serveStreamCompletion 执行 POST /v1/chat/completions（stream=true）的完整串行 SSE 状态机。
// 本地 gRPC Worker 流与远程 OpenAI 兼容 HTTP 流共用同一状态机与错误/背压/写超时保护。
//
// 生命周期与资源归属：
//   - 外层 entryHandlerLimitMiddleware 持有入口 Handler 名额直到本函数返回；调度器 Lease 由请求 Handler 持有，
//     在本函数及调用方错误处理/响应写出全部返回后通过唯一 defer 释放；
//   - 若 openStream 返回的流实现了 io.Closer（如远程 HTTP 响应体封装），本函数通过 defer Close()
//     确保正常结束、上游报错、下游写失败或客户端取消时均可靠关闭底层响应体；
//   - 本函数通过调用方传入的 cancelRPC 在任一错误、协议违约或下游写失败时立即取消上游流，
//     不新建额外 goroutine，也不在 Recv 与 SSE Write/Flush 之间引入无界缓冲。
func serveStreamCompletion(
	c *gin.Context,
	cfg RouterConfig,
	openStream func(ctx context.Context) (GenerateChunkStream, error),
	mapErr func(reqCtx, rpcCtx context.Context, err error) (APIError, bool),
	onUpstreamErr func(error),
	isLocalGRPC bool,
	reqID string,
	entryTime time.Time,
	reqCtx context.Context,
	rpcCtx context.Context,
	cancelRPC context.CancelFunc,
	effectiveDeadline time.Time,
	parsed ParsedRequest,
) {
	modelAlias := parsed.Pool.ModelAlias
	if modelAlias == "" {
		modelAlias = cfg.Pool.ModelAlias
	}
	var outcomeSettled bool
	settleOutcome := func(outcome string) {
		if outcomeSettled {
			return
		}
		outcomeSettled = true
		cfg.Metrics.ObserveStreamOutcome(modelAlias, outcome)
		if sp := trace.SpanFromContext(rpcCtx); sp.IsRecording() {
			sp.SetAttributes(attribute.String("stream.outcome", outcome))
			if outcome != observability.StreamOutcomeCompleted {
				sp.SetStatus(otelcodes.Error, outcome)
			}
		}
	}
	if openStream == nil {
		settleOutcome(observability.StreamOutcomeFailed)
		writeAPIError(c, *newInternalError("streaming_not_configured", "streaming backend client is not configured"))
		return
	}
	if mapErr == nil {
		mapErr = MapGRPCError
	}

	// 远程 HTTP 调用没有 otelgrpc 自动埋点，由本协程持有独立上游 Span 覆盖建连、头部等待与完整 Recv 生命周期；
	// 上游是否完成与 Gateway 下游交付由两个独立事实决定：上游 Span 只在上游建立/读取/终止边界结算，
	// Gateway 根 Span 仍由 settleOutcome 唯一结算。本地 gRPC 上游 Span 由 otelgrpc StatsHandler 生成，不重复创建。
	var (
		upstreamSpan    trace.Span
		upstreamSettled bool
	)
	finishUpstream := func(outcome, errorCode string) {
		if upstreamSpan == nil || upstreamSettled {
			return
		}
		upstreamSettled = true
		markSpanTerminal(upstreamSpan, outcome, errorCode)
		upstreamSpan.End()
	}
	finishUpstreamAPIError := func(apiErr APIError) {
		if upstreamSpan == nil || upstreamSettled {
			return
		}
		upstreamSettled = true
		markSpanAPIError(upstreamSpan, apiErr)
		upstreamSpan.End()
	}
	streamCtx := rpcCtx
	if !isLocalGRPC {
		streamCtx, upstreamSpan = observability.Tracer().Start(rpcCtx, "gateway.remote.stream")
		// 兜底：任何异常提前返回都结束上游 Span 并按其被调用方提前终止记录，避免泄漏未结束 Span。
		defer finishUpstream(observability.StreamOutcomeCancelled, "")
	}

	// 重要边界：建流返回 err == nil 仅表示客户端建流成功，绝不提前提交 HTTP 200，
	// 也不计作推理成功；上游参数校验、满载、排空或流内协议错误往往在首次 Recv() 才到达。
	openStart := cfg.Now()
	stream, err := openStream(streamCtx)
	if isLocalGRPC {
		openOutcome := "ok"
		if err != nil {
			openOutcome = "error"
		}
		cfg.Metrics.ObserveGRPCStreamOpen(modelAlias, openOutcome, cfg.Now().Sub(openStart))
	}
	if err != nil {
		if onUpstreamErr != nil {
			onUpstreamErr(err)
		}
		mappedErr, clientCanceled := mapErr(reqCtx, rpcCtx, err)
		if clientCanceled {
			finishUpstream(observability.StreamOutcomeCancelled, "")
			settleOutcome(observability.StreamOutcomeCancelled)
			cfg.Logger.Info("gateway stream cancelled during open",
				"request_id", reqID,
				"outcome", "cancelled",
			)
			return
		}
		finishUpstreamAPIError(mappedErr)
		if mappedErr.Code == "request_timeout" {
			settleOutcome(observability.StreamOutcomeExpired)
		} else {
			settleOutcome(observability.StreamOutcomeFailed)
		}
		cfg.Logger.Warn("gateway upstream stream open failed",
			"request_id", reqID,
			"http_status", mappedErr.Status,
			"error_code", mappedErr.Code,
			"grpc_code", status.Code(err).String(),
		)
		writeAPIError(c, mappedErr)
		if isLocalGRPC {
			if reason, ok := workerRejectionReason(mappedErr, err); ok {
				observeGatewayRejection(c, reason)
			}
		}
		return
	}
	if closer, ok := stream.(io.Closer); ok {
		defer func() {
			_ = closer.Close()
		}()
	}

	completionID := "chatcmpl-" + reqID
	created := cfg.Now().Unix()
	writer := newSSEStreamWriter(c, reqCtx, reqID, cfg.StreamWriteTimeout, effectiveDeadline, cfg.Now, cfg.Logger)
	defer writer.clearWriteDeadlineOnCleanExit()

	recvStart := cfg.Now()
	settleWithRecv := func(outcome string) {
		if !outcomeSettled && isLocalGRPC {
			cfg.Metrics.ObserveGRPCStreamRecv(modelAlias, outcome, cfg.Now().Sub(recvStart))
		}
		settleOutcome(outcome)
	}

	var (
		state            = streamStateInit
		pendingFinal     *inferencev1.FinalChunk
		ttftTextRecorded bool
		ttftToolRecorded bool
	)

	failStream := func(apiErr APIError, logReason string, grpcCode string) {
		if apiErr.Code == "request_timeout" {
			settleWithRecv(observability.StreamOutcomeExpired)
		} else {
			settleWithRecv(observability.StreamOutcomeFailed)
		}
		cancelRPC()
		if !writer.committed {
			// 首帧尚未提交 HTTP 200：按统一非流式 JSON 错误信封与准确 HTTP 状态码响应。
			cfg.Logger.Warn("gateway stream failed before first event",
				"request_id", reqID,
				"reason", logReason,
				"http_status", apiErr.Status,
				"error_code", apiErr.Code,
				"grpc_code", grpcCode,
			)
			writeAPIError(c, apiErr)
			return
		}
		// 响应已提交为 HTTP 200 SSE：不能修改状态码；若下游仍可写则发一条 SSE error 事件后立即结束，
		// 严禁补发成功 [DONE]，严禁自动重试。
		cfg.Logger.Warn("gateway stream failed after commit",
			"request_id", reqID,
			"reason", logReason,
			"error_code", apiErr.Code,
			"grpc_code", grpcCode,
			"outcome", "failed",
		)
		if writer.writeFailed {
			return
		}
		errFrame, encErr := encodeSSEErrorEvent(apiErr)
		if encErr != nil {
			return
		}
		if wErr := writer.writeErrorFrame(errFrame); wErr != nil {
			cfg.Logger.Warn("gateway failed to write sse error event",
				"request_id", reqID,
				"err", wErr,
			)
		}
	}

	// failUpstream 用于上游协议/读取错误：先结束上游 Span 并记录对应有限错误码，再结算根 Span。
	failUpstream := func(apiErr APIError, logReason string, grpcCode string) {
		finishUpstreamAPIError(apiErr)
		failStream(apiErr, logReason, grpcCode)
	}

	// handleWriteError 统一区分五类写路径失败：
	//  1. 写入前总预算耗尽（errStreamBudgetExhausted）-> 走 failStream 返回 504 JSON 或有界 SSE timeout error；
	//  2. 底层 Writer 不支持 SetWriteDeadline（errWriteDeadlineUnsupported）-> 未提交首帧返回 500 JSON，已提交则立即中止；
	//  3. HTTP 客户端主动取消（reqCtx Canceled）-> 立即取消 RPC 并静默记录取消，不向已断开客户端写错误；
	//  4. SetWriteDeadline 返回普通错误（*writeDeadlineError）-> 立即取消 RPC；首帧前仅提交明确 500 状态头
	//     （HTTP/1.x 附 Connection: close，禁止写正文以免无界阻塞，同时防止 Gin 默认提交空 HTTP 200）；首帧后直接中止；
	//  5. 真实下游 Write/Flush 失败（此时首帧必然已提交且 writer.writeFailed==true）-> 立即取消 RPC 并记录失败，不再向损坏连接写错误帧。
	handleWriteError := func(wErr error, stage string) {
		if errors.Is(wErr, errStreamBudgetExhausted) {
			timeoutErr := *newRequestTimeoutError("inference request timed out")
			finishUpstreamAPIError(timeoutErr)
			failStream(timeoutErr, stage+"_budget_exhausted", "DeadlineExceeded")
			return
		}
		if errors.Is(wErr, errWriteDeadlineUnsupported) {
			finishUpstream(observability.StreamOutcomeCancelled, "")
			failStream(*newInternalError("sse_write_deadline_unsupported", "streaming response writer does not support write deadline"), stage+"_write_deadline_unsupported", "Internal")
			return
		}
		cancelRPC()
		if errors.Is(wErr, context.Canceled) || errors.Is(reqCtx.Err(), context.Canceled) {
			finishUpstream(observability.StreamOutcomeCancelled, "")
			settleWithRecv(observability.StreamOutcomeCancelled)
			cfg.Logger.Info("gateway stream cancelled before/during write",
				"request_id", reqID,
				"stage", stage,
				"committed", writer.committed,
				"outcome", "cancelled",
			)
			return
		}
		// 下游写入失败会顺带取消尚未完成的上游流；这属于调用方/下游提前终止，不是上游自身故障。
		finishUpstream(observability.StreamOutcomeCancelled, "")
		settleWithRecv(observability.StreamOutcomeFailed)
		var wdErr *writeDeadlineError
		if errors.As(wErr, &wdErr) {
			cfg.Logger.Warn("gateway failed to set sse write deadline",
				"request_id", reqID,
				"stage", stage,
				"committed", writer.committed,
				"outcome", "failed",
				"err", wdErr.err,
			)
			if !writer.committed && !c.Writer.Written() {
				if c.Request != nil && c.Request.ProtoMajor < 2 {
					c.Header("Connection", "close")
				}
				c.AbortWithStatus(http.StatusInternalServerError)
			}
			return
		}
		cfg.Logger.Warn("gateway sse downstream write failed",
			"request_id", reqID,
			"stage", stage,
			"outcome", "failed",
			"err", wErr,
		)
	}

	for {
		chunk, recvErr := stream.Recv()
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) {
				if state != streamStateAwaitEOF || pendingFinal == nil {
					failUpstream(
						*newBadGatewayError("upstream_unexpected_eof", "upstream stream ended before final chunk"),
						"unexpected_eof",
						"OK",
					)
					return
				}

				// 收到唯一合法 final 且读取到正常 io.EOF 即确认上游流完成；此后下游写入失败只影响根 Span。
				finishUpstream(observability.StreamOutcomeCompleted, "")
				// 仅在收到唯一合法 final 且读取到正常 io.EOF 后，才确认上游流成功并输出终态帧与唯一 [DONE]。
				finishFrame, usageFrame, encErr := encodeTerminalSSEFrames(
					completionID,
					created,
					modelAlias,
					pendingFinal,
					parsed.IncludeUsage,
					cfg.MaxSSEEventBytes,
				)
				if encErr != nil {
					failStream(*encErr, "terminal_encode_failed", "OK")
					return
				}
				if wErr := writer.writeFrame(finishFrame); wErr != nil {
					handleWriteError(wErr, "final")
					return
				}
				if usageFrame != nil {
					if wErr := writer.writeFrame(usageFrame); wErr != nil {
						handleWriteError(wErr, "usage")
						return
					}
				}
				if wErr := writer.writeFrame(sseDoneFrame); wErr != nil {
					handleWriteError(wErr, "done")
					return
				}
				// 仅在 FinalChunk + 正常 io.EOF + finish/usage/[DONE] 全部写入且 FlushError()==nil 后计 completed。
				settleWithRecv(observability.StreamOutcomeCompleted)
				return
			}

			// 非 EOF 错误：先在取消 rpcCtx 前按原始上下文判定是否为真实实例可用性故障并同步隔离，
			// 再取消流并区分客户端断开、网关总超时或上游故障；绝不重放或切换节点。
			if onUpstreamErr != nil {
				onUpstreamErr(recvErr)
			}
			cancelRPC()
			mappedErr, clientCanceled := mapErr(reqCtx, rpcCtx, recvErr)
			if clientCanceled {
				finishUpstream(observability.StreamOutcomeCancelled, "")
				settleWithRecv(observability.StreamOutcomeCancelled)
				cfg.Logger.Info("gateway stream cancelled by client",
					"request_id", reqID,
					"committed", writer.committed,
					"outcome", "cancelled",
				)
				return
			}
			finishUpstreamAPIError(mappedErr)
			if !writer.committed && isLocalGRPC {
				if reason, ok := workerRejectionReason(mappedErr, recvErr); ok {
					observeGatewayRejection(c, reason)
				}
			}
			failStream(mappedErr, "recv_error", status.Code(recvErr).String())
			return
		}

		if chunk == nil || chunk.Payload == nil {
			failUpstream(
				*newBadGatewayError("upstream_protocol_error", "upstream stream returned empty chunk payload"),
				"empty_payload",
				"OK",
			)
			return
		}

		switch p := chunk.Payload.(type) {
		case *inferencev1.GenerateChunk_Delta:
			if state == streamStateAwaitEOF {
				failUpstream(
					*newBadGatewayError("upstream_protocol_error", "upstream stream emitted delta after final chunk"),
					"delta_after_final",
					"OK",
				)
				return
			}
			frame, protoErr := encodeDeltaSSEFrame(completionID, created, modelAlias, p.Delta, cfg.MaxSSEEventBytes)
			if protoErr != nil {
				failUpstream(*protoErr, "invalid_delta", "OK")
				return
			}
			if wErr := writer.writeFrame(frame); wErr != nil {
				handleWriteError(wErr, "delta")
				return
			}
			// TTFT 严格以首个成功向下游刷出（FlushError()==nil）的非空文本增量为终点；
			// 排除单独 role 帧、缺失 content 与显式空串 ""，且保留合法空白文本（不 TrimSpace）。
			// 纯工具调用流独立记录首个有效工具增量耗时（kind="tool"），绝不伪造文本 TTFT 为 0。
			if !ttftTextRecorded && p.Delta.Content != nil && *p.Delta.Content != "" {
				ttftTextRecorded = true
				cfg.Metrics.ObserveTTFT(modelAlias, observability.TTFTKindText, cfg.Now().Sub(entryTime))
				trace.SpanFromContext(rpcCtx).AddEvent("first_text_delta")
			}
			if !ttftToolRecorded && len(p.Delta.ToolCalls) > 0 {
				ttftToolRecorded = true
				cfg.Metrics.ObserveTTFT(modelAlias, observability.TTFTKindTool, cfg.Now().Sub(entryTime))
				trace.SpanFromContext(rpcCtx).AddEvent("first_tool_delta")
			}
			state = streamStateStreaming

		case *inferencev1.GenerateChunk_Final:
			if state == streamStateAwaitEOF {
				failUpstream(
					*newBadGatewayError("upstream_protocol_error", "upstream stream emitted duplicate final chunk"),
					"duplicate_final",
					"OK",
				)
				return
			}
			if err := validateFinalChunk(p.Final); err != nil {
				failUpstream(
					*newBadGatewayError("upstream_protocol_error", err.Error()),
					"invalid_final",
					"OK",
				)
				return
			}
			// 暂存唯一合法 final，等待下一次 Recv() 确认正常 io.EOF 后再输出 finish_reason、usage 与 [DONE]。
			pendingFinal = p.Final
			state = streamStateAwaitEOF

		default:
			failUpstream(
				*newBadGatewayError("upstream_protocol_error", "upstream stream returned unsupported chunk payload"),
				"unsupported_payload",
				"OK",
			)
			return
		}
	}
}

func encodeDeltaSSEFrame(
	completionID string,
	created int64,
	modelAlias string,
	delta *inferencev1.DeltaChunk,
	maxEventBytes int,
) ([]byte, *APIError) {
	if delta == nil {
		return nil, newBadGatewayError("upstream_protocol_error", "upstream stream returned nil delta")
	}
	if delta.Role == nil && delta.Content == nil && len(delta.ToolCalls) == 0 {
		return nil, newBadGatewayError("upstream_protocol_error", "upstream stream returned empty delta chunk")
	}

	var rolePtr *string
	if delta.Role != nil {
		if *delta.Role != "assistant" {
			return nil, newBadGatewayError("upstream_protocol_error", "upstream stream returned invalid delta role")
		}
		v := *delta.Role
		rolePtr = &v
	}

	var contentPtr *string
	if delta.Content != nil {
		v := *delta.Content
		contentPtr = &v
	}

	var toolCalls []StreamToolCallDeltaDTO
	if len(delta.ToolCalls) > 0 {
		toolCalls = make([]StreamToolCallDeltaDTO, 0, len(delta.ToolCalls))
		for _, tc := range delta.ToolCalls {
			if tc == nil || tc.Index < 0 {
				return nil, newBadGatewayError("upstream_protocol_error", "upstream stream returned malformed tool call delta")
			}
			if tc.Type != "" && tc.Type != "function" {
				return nil, newBadGatewayError("upstream_protocol_error", "upstream stream returned unsupported tool call type")
			}
			if tc.Id == "" && tc.Type == "" && tc.FunctionName == "" && tc.ArgumentsDelta == "" {
				return nil, newBadGatewayError("upstream_protocol_error", "upstream stream returned empty tool call delta")
			}
			item := StreamToolCallDeltaDTO{
				Index: tc.Index,
				ID:    tc.Id,
				Type:  tc.Type,
			}
			if tc.FunctionName != "" || tc.ArgumentsDelta != "" {
				item.Function = &StreamFunctionCallDeltaDTO{
					Name:      tc.FunctionName,
					Arguments: tc.ArgumentsDelta,
				}
			}
			toolCalls = append(toolCalls, item)
		}
	}

	chunkDTO := StreamChunkResponseDTO{
		ID:      completionID,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   modelAlias,
		Choices: []StreamChoiceResponseDTO{
			{
				Index: 0,
				Delta: StreamDeltaResponseDTO{
					Role:      rolePtr,
					Content:   contentPtr,
					ToolCalls: toolCalls,
				},
				FinishReason: nil,
			},
		},
	}
	return marshalBoundedSSEEvent(chunkDTO, maxEventBytes)
}

func validateFinalChunk(final *inferencev1.FinalChunk) error {
	if final == nil {
		return errors.New("upstream stream returned nil final chunk")
	}
	if final.FinishReason == "" {
		return errors.New("upstream stream final chunk omitted finish_reason")
	}
	if final.Usage != nil {
		if final.Usage.PromptTokens != nil && *final.Usage.PromptTokens < 0 {
			return errors.New("upstream stream final chunk has negative prompt_tokens")
		}
		if final.Usage.CompletionTokens != nil && *final.Usage.CompletionTokens < 0 {
			return errors.New("upstream stream final chunk has negative completion_tokens")
		}
		if final.Usage.TotalTokens != nil && *final.Usage.TotalTokens < 0 {
			return errors.New("upstream stream final chunk has negative total_tokens")
		}
	}
	return nil
}

func encodeTerminalSSEFrames(
	completionID string,
	created int64,
	modelAlias string,
	final *inferencev1.FinalChunk,
	includeUsage bool,
	maxEventBytes int,
) (finishFrame []byte, usageFrame []byte, apiErr *APIError) {
	reason := final.FinishReason
	finishDTO := StreamChunkResponseDTO{
		ID:      completionID,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   modelAlias,
		Choices: []StreamChoiceResponseDTO{
			{
				Index:        0,
				Delta:        StreamDeltaResponseDTO{},
				FinishReason: &reason,
			},
		},
	}
	finishFrame, apiErr = marshalBoundedSSEEvent(finishDTO, maxEventBytes)
	if apiErr != nil {
		return nil, nil, apiErr
	}

	if includeUsage && final.Usage != nil {
		usageDTO := convertUsageToDTO(final.Usage)
		usageChunk := StreamChunkResponseDTO{
			ID:      completionID,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   modelAlias,
			Choices: []StreamChoiceResponseDTO{},
			Usage:   usageDTO,
		}
		usageFrame, apiErr = marshalBoundedSSEEvent(usageChunk, maxEventBytes)
		if apiErr != nil {
			return nil, nil, apiErr
		}
	}
	return finishFrame, usageFrame, nil
}

func convertUsageToDTO(u *inferencev1.Usage) *UsageResponseDTO {
	if u == nil {
		return nil
	}
	out := &UsageResponseDTO{}
	if u.PromptTokens != nil {
		v := *u.PromptTokens
		out.PromptTokens = &v
	}
	if u.CompletionTokens != nil {
		v := *u.CompletionTokens
		out.CompletionTokens = &v
	}
	if u.TotalTokens != nil {
		v := *u.TotalTokens
		out.TotalTokens = &v
	}
	return out
}

func encodeSSEErrorEvent(apiErr APIError) ([]byte, error) {
	raw, err := json.Marshal(apiErr.Response())
	if err != nil {
		return nil, err
	}
	return formatSSEDataLine(raw)
}

func marshalBoundedSSEEvent(v any, maxEventBytes int) ([]byte, *APIError) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, newInternalError("sse_encode_error", "failed to encode stream event")
	}
	frame, err := formatSSEDataLine(raw)
	if err != nil {
		return nil, newInternalError("sse_encode_error", "invalid stream event framing")
	}
	if maxEventBytes > 0 && len(frame) > maxEventBytes {
		return nil, newBadGatewayError("sse_event_too_large", "upstream stream event exceeds maximum allowed size")
	}
	return frame, nil
}

func formatSSEDataLine(payload []byte) ([]byte, error) {
	if bytes.IndexAny(payload, "\r\n") >= 0 {
		return nil, fmt.Errorf("sse data payload must be single-line")
	}
	frame := make([]byte, 0, len("data: ")+len(payload)+len("\n\n"))
	frame = append(frame, "data: "...)
	frame = append(frame, payload...)
	frame = append(frame, '\n', '\n')
	return frame, nil
}
