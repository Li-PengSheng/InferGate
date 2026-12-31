package gateway

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/status"
)

const (
	// HeaderRequestID 为所有 Gateway HTTP 响应携带的内部唯一请求标识头。
	HeaderRequestID = "X-Request-ID"

	ctxKeyRequestID     = "infergate.request_id"
	ctxKeyEntryTime     = "infergate.entry_time"
	ctxKeyEntryDeadline = "infergate.entry_deadline"
	ctxKeyIdentity      = "infergate.client_identity"
	ctxKeyMetricsPool   = "infergate.metrics_pool"
	ctxKeyMetricsOp     = "infergate.metrics_op"
	ctxKeyMetricsRoute  = "infergate.metrics_route"
	ctxKeyMetricsObj    = "infergate.metrics_obj"
)

// ClientIdentity 描述静态 Bearer 鉴权后绑定的调用方身份与优先级。
// 当前唯一静态密钥映射为普通优先级；Priority 字段尚未被调度策略消费，不承诺多密钥优先级调度。
type ClientIdentity struct {
	ID       string
	Priority string
}

// UnaryWorkerClient 抽象非流式推理 RPC 客户端，便于单元测试注入可控桩与同步信号，
// 生产环境由 internal/workerclient.Client 实现并复用单个 grpc.ClientConn。
type UnaryWorkerClient interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

// WorkerClientResolver 按调度器 Lease.InstanceID 解析对应静态 Worker 实例的复用客户端。
// 找不到目标实例时必须返回 false，严禁静默回退到默认或首个 Worker。
type WorkerClientResolver interface {
	Resolve(instanceID string) (UnaryWorkerClient, StreamWorkerClient, bool)
}

// InstanceHealthReporter 在推理 RPC 出现真实实例可用性故障时同步隔离对应实例。
// 调用顺序约定：必须在 defer lease.Release() 之前同步调用，防止故障节点被等待队首立即重选。
type InstanceHealthReporter interface {
	ReportFailure(instanceID string, reason scheduler.UnavailableReason)
}

// RemotePoolClient 抽象 Gateway 直连远程 OpenAI 兼容 HTTP 模型池的客户端能力，
// 不依赖 Worker 健康状态或 Worker Admission，由远程池独立限流保护。
type RemotePoolClient interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
	GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (GenerateChunkStream, error)
}

// RouterConfig 装配 Gateway Gin HTTP 路由所需的依赖与静态模型池配置。
type RouterConfig struct {
	ServiceName        string
	APIKey             string
	Pool               StaticPoolConfig
	RequestTimeout     time.Duration
	StreamWriteTimeout time.Duration
	MaxSSEEventBytes   int
	Limiter            *HandlerLimiter
	// WorkerResolver 按 Lease.InstanceID 解析目标静态 Worker 的复用客户端（必填，禁止静默回退默认节点）。
	WorkerResolver WorkerClientResolver
	// HealthReporter 可选；在本地 Worker RPC 返回真实可用性故障时先于 Lease.Release 同步隔离实例。
	HealthReporter InstanceHealthReporter
	// Scheduler 负责所有已注册模型池的单层有界 FIFO 排队、池并发上限与实例 local_reserved 原子预留。
	// 本地与远程池共用这一容量控制来源，不另设独立的远程入口限流器；由调用方（cmd/gateway）持有其完整生命周期并在停机时关闭。
	Scheduler *scheduler.Scheduler
	// RemotePool 可选远程 OpenAI 兼容池配置；非 nil 时必须同时提供 RemoteClient，
	// 且 RemotePool.ModelAlias 必须在 Scheduler 中注册并不得与本地 Pool.ModelAlias 冲突。
	RemotePool           *StaticPoolConfig
	RemoteRequestTimeout time.Duration
	RemoteClient         RemotePoolClient
	// Now 可选时钟注入（默认 time.Now），供单元测试以可控时钟确定性验证截止时间边界。
	Now func() time.Time
	// Metrics 可选 Gateway 独立 Prometheus 指标收集器（nil 时静默跳过，不阻塞任何路径）。
	Metrics *observability.GatewayMetrics
	Logger  *slog.Logger
}

var fallbackReqSeq atomic.Uint64

// NewRouter 构建基于 gin.New() 的 Gateway HTTP Handler。
//
// 关键工程决策：
//  1. 为什么 Gin 可以直接复用现有 internal/httpserver.Serve（标准 http.Server）：
//     *gin.Engine 实现了标准库 http.Handler 接口。将其注入已有 httpserver.Serve 而非调用 router.Run()，
//     可以完整保留 ReadHeaderTimeout、IdleTimeout、BaseContext 取消传播与限时优雅停机逻辑。
//  2. 为什么使用 gin.New() 而非 gin.Default()：
//     gin.Default() 自带的默认 Recovery/Logger 可能在 panic 时输出完整请求头（含 Authorization）或正文，
//     此处使用自定义 SafeRecovery 与脱敏结构化日志，杜绝凭据与用户提示词泄密。
//  3. 中间件顺序与 Abort 后 return 的必要性：
//     - 全局层：RequestID（锚定入口时间并设置 X-Request-ID）-> SafeRecovery（兜底 panic 返回 500 JSON）。
//     - GET /healthz 与 GET /readyz 注册在业务组之外，完全不受静态 Bearer 鉴权与入口 Handler 名额满载影响。
//     - 业务组（POST /v1/chat/completions）：BearerAuth -> EntryLimiter -> ChatHandler（含 1 MiB Body 限制）。
//     鉴权或限流失败必须同时调用 c.Abort() 并立即 return，否则 Gin 会继续执行同一切片中的后续中间件和 Handler。
func NewRouter(cfg RouterConfig) (http.Handler, error) {
	if cfg.ServiceName == "" {
		return nil, errors.New("gateway: service name is required")
	}
	if cfg.APIKey == "" {
		return nil, errors.New("gateway: api key is required")
	}
	if cfg.Pool.ModelAlias == "" || cfg.Pool.UpstreamModel == "" {
		return nil, errors.New("gateway: pool model alias and upstream model are required")
	}
	if cfg.RequestTimeout <= 0 {
		return nil, errors.New("gateway: request timeout must be positive")
	}
	if cfg.Limiter == nil {
		return nil, errors.New("gateway: handler limiter is required")
	}
	if cfg.WorkerResolver == nil {
		return nil, errors.New("gateway: worker resolver is required")
	}
	if cfg.Scheduler == nil {
		return nil, errors.New("gateway: scheduler is required")
	}
	if _, ok := cfg.Scheduler.PoolSnapshot(cfg.Pool.ModelAlias); !ok {
		return nil, fmt.Errorf("gateway: local pool %q is not registered in scheduler", cfg.Pool.ModelAlias)
	}
	if cfg.StreamWriteTimeout <= 0 {
		cfg.StreamWriteTimeout = DefaultStreamWriteTimeout
	}
	if cfg.MaxSSEEventBytes <= 0 {
		cfg.MaxSSEEventBytes = DefaultMaxSSEEventBytes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	pools := map[string]ModelPoolConfig{
		cfg.Pool.ModelAlias: {
			StaticPoolConfig: cfg.Pool,
			Kind:             PoolKindLocal,
			RequestTimeout:   cfg.RequestTimeout,
		},
	}
	maxBodyTimeout := cfg.RequestTimeout

	if cfg.RemotePool != nil {
		if cfg.RemotePool.ModelAlias == "" || cfg.RemotePool.UpstreamModel == "" {
			return nil, errors.New("gateway: remote pool model alias and upstream model are required")
		}
		if cfg.RemotePool.ModelAlias == cfg.Pool.ModelAlias {
			return nil, errors.New("gateway: remote pool model alias must not duplicate local pool alias")
		}
		if cfg.RemotePool.DefaultMaxTokens <= 0 || cfg.RemotePool.MaxOutputTokens < cfg.RemotePool.DefaultMaxTokens {
			return nil, errors.New("gateway: remote pool max_tokens bounds are invalid")
		}
		if cfg.RemoteClient == nil {
			return nil, errors.New("gateway: remote client is required when remote pool is configured")
		}
		if _, ok := cfg.Scheduler.PoolSnapshot(cfg.RemotePool.ModelAlias); !ok {
			return nil, fmt.Errorf("gateway: remote pool %q is not registered in scheduler", cfg.RemotePool.ModelAlias)
		}
		remoteTimeout := cfg.RemoteRequestTimeout
		if remoteTimeout <= 0 {
			remoteTimeout = cfg.RequestTimeout
		}
		if remoteTimeout > maxBodyTimeout {
			maxBodyTimeout = remoteTimeout
		}
		pools[cfg.RemotePool.ModelAlias] = ModelPoolConfig{
			StaticPoolConfig: *cfg.RemotePool,
			Kind:             PoolKindRemote,
			RequestTimeout:   remoteTimeout,
		}
	}

	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	// 显式关闭 Gin 默认的尾斜杠重定向与路径自动修正：
	//   - 避免对 POST /v1/chat/completions/ 或 GET /healthz/ 返回 307/301 HTML 重定向，
	//     并防止重定向逻辑在全局 RequestID 中间件之前短路导致缺失 X-Request-ID 与统一错误信封。
	// 开启 HandleMethodNotAllowed 并配合 NoMethod，确保对已注册路径使用错误 HTTP 方法时
	// 返回携带 X-Request-ID 的统一 405 JSON 错误。
	engine.RedirectTrailingSlash = false
	engine.RedirectFixedPath = false
	engine.HandleMethodNotAllowed = true
	// 关闭不信任代理头的默认转发行为，避免意外依赖伪造的 X-Forwarded-* 头。
	if err := engine.SetTrustedProxies(nil); err != nil {
		return nil, fmt.Errorf("gateway: disable trusted proxies: %w", err)
	}

	engine.Use(requestIDAndEntryDeadlineMiddleware(maxBodyTimeout, cfg.Now))
	// 指标中间件必须位于 SafeRecovery 外层：panic 时由 Recovery 先写出 500 或保持已提交状态，
	// 返回后指标 defer 才能读到真实最终状态，避免未提交 panic 被误记为默认 200。
	engine.Use(inferenceMetricsMiddleware(cfg.Metrics))
	engine.Use(safeRecoveryMiddleware(cfg.Logger))

	engine.NoRoute(func(c *gin.Context) {
		closeHTTP1ConnIfUnreadBody(c)
		writeAPIError(c, APIError{
			Status:  http.StatusNotFound,
			Message: "route not found",
			Type:    "not_found_error",
			Code:    "route_not_found",
		})
	})
	engine.NoMethod(func(c *gin.Context) {
		closeHTTP1ConnIfUnreadBody(c)
		writeAPIError(c, APIError{
			Status:  http.StatusMethodNotAllowed,
			Message: "method not allowed",
			Type:    "invalid_request_error",
			Code:    "method_not_allowed",
		})
	})

	// /healthz 仅表示进程存活，/readyz 表示配置加载完毕、调度器已启动且未进入关闭/排空。
	// 两者均不校验 Bearer、不占业务入口 Handler 名额、不入调度队列、不取 Lease，也不调用 Worker/远程 API。
	// /readyz 直接读取 Scheduler 的权威关闭状态，不把 Worker 健康、池容量或队列占用作为 Gateway 就绪条件。
	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":  "ok",
			"service": cfg.ServiceName,
		})
	})
	engine.GET("/readyz", func(c *gin.Context) {
		if !cfg.Scheduler.Ready() {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})

	v1 := engine.Group("/v1")
	v1.Use(staticBearerAuthMiddleware(cfg.APIKey, cfg.Logger))
	v1.Use(entryHandlerLimitMiddleware(cfg.Limiter, cfg.Logger))
	v1.POST("/chat/completions", chatCompletionsHandler(cfg, pools, maxBodyTimeout))

	return engine, nil
}

// requestIDAndEntryDeadlineMiddleware 为每个请求生成独立的网关内部 Request ID，
// 并从 HTTP 入口时刻锚定入口时间与默认读体超时截止时间。
//
// 绝不信任客户端发来的 X-Request-ID，防止日志伪造或跨请求碰撞；
// 同时把响应头提前写入，确保后续 400/401/404/413/429/5xx 均携带一致的 X-Request-ID。
func requestIDAndEntryDeadlineMiddleware(maxBodyTimeout time.Duration, nowFn func() time.Time) gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := newRequestID()
		now := nowFn()
		c.Set(ctxKeyRequestID, reqID)
		c.Set(ctxKeyEntryTime, now)
		c.Set(ctxKeyEntryDeadline, now.Add(maxBodyTimeout))
		c.Writer.Header().Set(HeaderRequestID, reqID)
		c.Next()
	}
}

// safeRecoveryMiddleware 捕获业务处理链路中的未预期 panic，返回统一 500 JSON 信封。
// 严禁记录 Authorization 头、完整请求体、提示词或工具参数，防止凭据和业务文本外泄。
func safeRecoveryMiddleware(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Error("gateway handler recovered from panic",
					"request_id", requestIDFromContext(c),
					"method", c.Request.Method,
					"path", c.FullPath(),
					"panic_type", fmt.Sprintf("%T", rec),
				)
				if !c.Writer.Written() {
					closeHTTP1ConnIfUnreadBody(c)
					writeAPIError(c, *newInternalError("internal_error", "internal server error"))
				}
				c.Abort()
			}
		}()
		c.Next()
	}
}

// staticBearerAuthMiddleware 校验唯一且合法的 Authorization: Bearer <key>。
//
// 严格要求请求仅携带恰好一个 Authorization Header（拒绝重复、正误混杂或逗号拼接的歧义凭据），
// 防止因仅读取首个 Header 值而掩盖上游代理或调用方注入的冲突凭据。
// 使用 subtle.ConstantTimeCompare 避免逐字节短路比较泄露密钥长度或前缀信息；
// 认证失败时调用 c.Abort() 并立即 return，绝不继续执行限流、读取大请求体或发起 Worker RPC，
// 也绝不把调用方密钥写入日志或透传给下游 Worker。
func staticBearerAuthMiddleware(expectedKey string, logger *slog.Logger) gin.HandlerFunc {
	expectedBytes := []byte(expectedKey)
	return func(c *gin.Context) {
		authHeaders := c.Request.Header.Values("Authorization")
		var (
			token string
			ok    bool
		)
		if len(authHeaders) == 1 {
			token, ok = extractBearerToken(authHeaders[0])
		}
		if !ok || subtle.ConstantTimeCompare([]byte(token), expectedBytes) != 1 {
			logger.Warn("gateway authentication failed",
				"request_id", requestIDFromContext(c),
				"path", c.FullPath(),
			)
			closeHTTP1ConnIfUnreadBody(c)
			apiErr := *newUnauthorizedError("invalid or missing bearer api key")
			writeAPIError(c, apiErr)
			observeGatewayRejection(c, apiErr.Code)
			c.Abort()
			return
		}

		c.Set(ctxKeyIdentity, ClientIdentity{
			ID:       "static-default",
			Priority: "normal",
		})
		c.Next()
	}
}

// entryHandlerLimitMiddleware 在读取大请求体和调用 RPC 之前以非阻塞方式申请入口 Handler 名额。
//
// 名额耗尽时立即返回 429 并 Abort+return；申请成功时通过 defer release() 建立唯一释放路径，
// 无论后续正常返回、参数报错、RPC 失败、客户端取消还是发生 panic，都会在退出本层时归还名额。
func entryHandlerLimitMiddleware(limiter *HandlerLimiter, logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		release, ok := limiter.TryAcquire()
		if !ok {
			logger.Warn("gateway entry handler limit reached",
				"request_id", requestIDFromContext(c),
				"path", c.FullPath(),
			)
			closeHTTP1ConnIfUnreadBody(c)
			apiErr := *newMaxHandlersError()
			writeAPIError(c, apiErr)
			observeGatewayRejection(c, apiErr.Code)
			c.Abort()
			return
		}
		defer release()
		c.Next()
	}
}

func chatCompletionsHandler(cfg RouterConfig, pools map[string]ModelPoolConfig, maxBodyTimeout time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := requestIDFromContext(c)
		reqCtx := c.Request.Context()
		entryTime := entryTimeFromContext(c, cfg.Now)

		// 读体阶段的有效截止时间：取所有已配置池最大超时与调用方 reqCtx.Deadline 的较早者，
		// 避免慢速请求体在解析目标池之前长期占用入口 Handler 名额。
		bodyReadDeadline := entryDeadlineFromContext(c, maxBodyTimeout, cfg.Now)
		if ctxDeadline, ok := reqCtx.Deadline(); ok && ctxDeadline.Before(bodyReadDeadline) {
			bodyReadDeadline = ctxDeadline
		}

		if err := reqCtx.Err(); err != nil {
			if errors.Is(err, context.Canceled) {
				cfg.Logger.Info("gateway request cancelled before reading body",
					"request_id", reqID,
					"outcome", "cancelled",
				)
				return
			}
			closeHTTP1ConnIfUnreadBody(c)
			writeAPIError(c, *newRequestTimeoutError("inference request timed out"))
			return
		}
		if !cfg.Now().Before(bodyReadDeadline) {
			closeHTTP1ConnIfUnreadBody(c)
			writeAPIError(c, *newRequestTimeoutError("inference request timed out"))
			return
		}

		// 阶段 1：1 MiB 请求体硬限制与真实连接读截止时间。
		// 对已声明超限的 Content-Length 直接快速拒绝，并在 HTTP/1.x 下显式设置 Connection: close，
		// 防止 net/http 在 finishRequest 时尝试排空未读请求体（最多 256 KiB）导致被慢客户端阻塞。
		if c.Request.ContentLength > MaxRequestBodyBytes {
			closeHTTP1Conn(c)
			apiErr := *newRequestTooLargeError()
			writeAPIError(c, apiErr)
			observeGatewayRejection(c, apiErr.Code)
			return
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, MaxRequestBodyBytes)

		// 使用标准库 http.ResponseController.SetReadDeadline 直接作用于底层 net.Conn 的读截止时间：
		//   - Gin v1.13 的 ResponseWriter 实现了 Unwrap() http.ResponseWriter，可穿透至 net/http 连接；
		//   - 直接在底层套接字中断阻塞的 Body.Read，无需派生无法回收的后台读取 goroutine；
		//   - 不依赖全局短 WriteTimeout，避免影响后续长时 SSE 流式输出；
		//   - 在 httptest.ResponseRecorder 等无真实连接环境下会返回 http.ErrNotSupported，按预期静默降级。
		rc := http.NewResponseController(c.Writer)
		readDeadlineSet := false
		if err := rc.SetReadDeadline(bodyReadDeadline); err == nil {
			readDeadlineSet = true
		} else if !errors.Is(err, http.ErrNotSupported) {
			cfg.Logger.Warn("gateway failed to set request body read deadline",
				"request_id", reqID,
				"err", err,
			)
		}

		// 阶段 2：严格解码外部 JSON、校验参数、按静态别名选择目标池并一次性解析 max_tokens 与流式选项。
		parsed, apiErr := DecodeAndParseRequestWithPools(c.Request.Body, reqID, pools)
		if readDeadlineSet {
			// 请求体读取结束后立即清除读截止时间，避免残留截止时间污染：
			//   1) net/http 在上游调用期间的后台客户端断连探测；
			//   2) 同一 Keep-Alive TCP 连接上的后续正常请求。
			_ = rc.SetReadDeadline(time.Time{})
		}
		if apiErr != nil {
			// 必须先判断 504（读超时）与 413（请求体超限），再判断 reqCtx.Err() == context.Canceled：
			// Go 标准库 net/http 的 connReader.handleReadError 在 SetReadDeadline 触发 os.ErrDeadlineExceeded
			// 时会同步调用 cr.conn.cancelCtx()，导致 reqCtx.Err() 也变成 context.Canceled。
			// 若先检查 reqCtx.Err()，会把真实的慢请求体超时误判为客户端取消并吞掉 504 响应。
			if apiErr.Status == http.StatusGatewayTimeout || apiErr.Status == http.StatusRequestEntityTooLarge {
				// 读超时或超限时 TCP 流上仍残留未读请求体，必须在 HTTP/1.x 下声明 Connection: close，
				// 防止 net/http 在 finishRequest 阶段尝试排空未读字节导致再次阻塞或破坏 Keep-Alive 帧边界。
				closeHTTP1Conn(c)
				writeAPIError(c, *apiErr)
				if apiErr.Status == http.StatusRequestEntityTooLarge {
					observeGatewayRejection(c, apiErr.Code)
				}
				return
			}
			if errors.Is(reqCtx.Err(), context.Canceled) {
				closeHTTP1Conn(c)
				cfg.Logger.Info("gateway request cancelled while reading body",
					"request_id", reqID,
					"outcome", "cancelled",
				)
				return
			}
			writeAPIError(c, *apiErr)
			observeGatewayRejection(c, apiErr.Code)
			return
		}

		// 阶段 3：按已选定目标池的端到端超时预算计算最终 effectiveDeadline（扣除请求体读取耗时）。
		c.Set(ctxKeyMetricsPool, parsed.Pool.ModelAlias)
		if parsed.Stream {
			c.Set(ctxKeyMetricsOp, "stream")
		} else {
			c.Set(ctxKeyMetricsOp, "unary")
		}
		poolTimeout := parsed.Pool.RequestTimeout
		if poolTimeout <= 0 {
			poolTimeout = cfg.RequestTimeout
		}
		effectiveDeadline := entryTime.Add(poolTimeout)
		if ctxDeadline, ok := reqCtx.Deadline(); ok && ctxDeadline.Before(effectiveDeadline) {
			effectiveDeadline = ctxDeadline
		}
		if !cfg.Now().Before(effectiveDeadline) {
			writeAPIError(c, *newRequestTimeoutError("inference request timed out"))
			return
		}

		// 从 HTTP Request Context 派生上游调用 Context，绝不使用 context.Background 切断取消传播：
		// 当 HTTP 客户端断开连接时，reqCtx 取消会立即传递到 rpcCtx，触发 Worker gRPC 或远程 HTTP 取消。
		opName := "unary"
		if parsed.Stream {
			opName = "stream"
		}
		traceCtx, rootSpan := observability.Tracer().Start(reqCtx, "gateway.chat_completions")
		rootSpan.SetAttributes(
			attribute.String("pool", parsed.Pool.ModelAlias),
			attribute.String("operation", opName),
		)
		defer rootSpan.End()

		rpcCtx, cancel := context.WithDeadline(traceCtx, effectiveDeadline)
		defer cancel()

		if err := rpcCtx.Err(); err != nil {
			mappedErr, clientCanceled := MapGRPCError(reqCtx, rpcCtx, err)
			if clientCanceled {
				markSpanTerminal(rootSpan, observability.StreamOutcomeCancelled, "")
				cfg.Logger.Info("gateway request cancelled before upstream call",
					"request_id", reqID,
					"outcome", "cancelled",
				)
				return
			}
			markSpanAPIError(rootSpan, mappedErr)
			writeAPIError(c, mappedErr)
			return
		}

		// 阶段 3.5：向对应模型池调度器提交单层有界 FIFO 排队与原子容量预留申请。
		// 仅在取得 Lease 后才允许执行后端 RPC 或远程 HTTP；排队期间绝不提交 HTTP 200，
		// 且端到端总截止时间 effectiveDeadline 始终从入口锚定，不在出队派发时重置。
		// 排队等待路径不执行同步入队日志回调，避免慢日志阻塞 Lease 接收或取消归还。
		waitCtx, waitSpan := observability.Tracer().Start(rpcCtx, "gateway.scheduler.wait")
		lease, waitStats, schedErr := cfg.Scheduler.SubmitWithStats(waitCtx, parsed.Pool.ModelAlias, effectiveDeadline)
		waitSpan.SetAttributes(
			attribute.String("pool", parsed.Pool.ModelAlias),
			attribute.Bool("queued", waitStats.Queued),
		)
		if schedErr != nil {
			waitSpan.SetStatus(otelcodes.Error, queueWaitOutcome(schedErr))
		} else if lease != nil && lease.InstanceID() != "" {
			waitSpan.SetAttributes(attribute.String("instance_id", lease.InstanceID()))
		}
		waitSpan.End()
		if waitStats.Queued {
			cfg.Metrics.ObserveQueueWait(parsed.Pool.ModelAlias, queueWaitOutcome(schedErr), waitStats.WaitDuration)
		}
		if schedErr != nil {
			mappedErr, clientCanceled := MapSchedulerError(parsed.Pool.Kind, reqCtx, rpcCtx, schedErr)
			if clientCanceled {
				markSpanTerminal(rootSpan, observability.StreamOutcomeCancelled, "")
				cfg.Logger.Info("gateway request cancelled while queued",
					"request_id", reqID,
					"model_alias", parsed.Pool.ModelAlias,
					"outcome", "cancelled",
				)
				return
			}
			markSpanAPIError(rootSpan, mappedErr)
			cfg.Logger.Warn("gateway scheduler rejected request",
				"request_id", reqID,
				"model_alias", parsed.Pool.ModelAlias,
				"http_status", mappedErr.Status,
				"error_code", mappedErr.Code,
			)
			writeAPIError(c, mappedErr)
			if isSchedulerRejection(schedErr) {
				observeGatewayRejection(c, mappedErr.Code)
			}
			return
		}
		// 唯一预留释放路径：覆盖整个本地 Unary/SSE 或远程 Unary/SSE 执行生命周期，
		// 绝不在建流成功或收到首帧时提前释放，确保执行结束后立即归还池与实例 local_reserved 并唤醒队首。
		defer lease.Release()

		// 阶段 4（远程池直连 HTTP 分支）：完全独立于 Worker 健康状态与 Worker Admission，
		// 流式与非流式复用统一调度预留、DTO 转换与 SSE 状态机。
		if parsed.Pool.Kind == PoolKindRemote {
			if parsed.Stream {
				openRemote := func(ctx context.Context) (GenerateChunkStream, error) {
					return cfg.RemoteClient.GenerateStream(ctx, parsed.Generate, parsed.IncludeUsage)
				}
				serveStreamCompletion(c, cfg, openRemote, MapUpstreamError, nil, false, reqID, entryTime, reqCtx, rpcCtx, cancel, effectiveDeadline, parsed)
				return
			}

			remoteCtx, remoteSpan := observability.Tracer().Start(rpcCtx, "gateway.remote.generate")
			pbResp, err := cfg.RemoteClient.Generate(remoteCtx, parsed.Generate)
			if err != nil {
				mappedErr, clientCanceled := MapUpstreamError(reqCtx, rpcCtx, err)
				if clientCanceled {
					markSpanTerminal(remoteSpan, observability.StreamOutcomeCancelled, "")
					remoteSpan.End()
					markSpanTerminal(rootSpan, observability.StreamOutcomeCancelled, "")
					cfg.Logger.Info("gateway remote request cancelled",
						"request_id", reqID,
						"outcome", "cancelled",
					)
					return
				}
				markSpanAPIError(remoteSpan, mappedErr)
				remoteSpan.End()
				markSpanAPIError(rootSpan, mappedErr)
				cfg.Logger.Warn("gateway remote upstream call failed",
					"request_id", reqID,
					"http_status", mappedErr.Status,
					"error_code", mappedErr.Code,
				)
				writeAPIError(c, mappedErr)
				return
			}
			// 上游调用结果已明确，先结束上游 Span，再执行响应转换与下游写入。
			markSpanTerminal(remoteSpan, observability.StreamOutcomeCompleted, "")
			remoteSpan.End()

			httpResp, apiErr := FromGenerateResponse(reqID, parsed.Pool.ModelAlias, pbResp)
			if apiErr != nil {
				markSpanAPIError(rootSpan, *apiErr)
				cfg.Logger.Warn("gateway invalid remote upstream response",
					"request_id", reqID,
					"error_code", apiErr.Code,
				)
				writeAPIError(c, *apiErr)
				return
			}
			markSpanTerminal(rootSpan, observability.StreamOutcomeCompleted, "")
			c.JSON(http.StatusOK, httpResp)
			return
		}

		// 阶段 4（本地池 gRPC 分支）：严格按调度器颁发的 Lease.InstanceID 解析对应复用 ClientConn，
		// 严禁二次独立选点或在找不到实例时静默回退默认 Worker。
		instanceID := lease.InstanceID()
		unaryClient, streamClient, resolved := cfg.WorkerResolver.Resolve(instanceID)
		if !resolved || unaryClient == nil {
			apiErr := *newInternalError("worker_instance_not_found", "internal server error")
			markSpanAPIError(rootSpan, apiErr)
			cfg.Logger.Error("gateway resolved missing worker instance for lease",
				"request_id", reqID,
				"instance_id", instanceID,
			)
			writeAPIError(c, apiErr)
			return
		}

		// 在归还 Lease（defer lease.Release）之前同步隔离真实可用性故障，
		// 避免故障节点在归还名额后立刻被等待队列队首重新选中；当前请求绝不重放或跨节点重试。
		reportIfFault := func(rpcErr error) {
			if cfg.HealthReporter == nil {
				return
			}
			if reason, isFault := ClassifyWorkerAvailabilityFault(reqCtx, rpcCtx, rpcErr); isFault {
				cfg.HealthReporter.ReportFailure(instanceID, reason)
			}
		}

		if parsed.Stream {
			var openLocal func(ctx context.Context) (GenerateChunkStream, error)
			if streamClient != nil {
				openLocal = func(ctx context.Context) (GenerateChunkStream, error) {
					return streamClient.GenerateStream(ctx, parsed.Generate)
				}
			}
			serveStreamCompletion(c, cfg, openLocal, MapGRPCError, reportIfFault, true, reqID, entryTime, reqCtx, rpcCtx, cancel, effectiveDeadline, parsed)
			return
		}

		pbResp, err := unaryClient.Generate(rpcCtx, parsed.Generate)
		if err != nil {
			reportIfFault(err)
			mappedErr, clientCanceled := MapGRPCError(reqCtx, rpcCtx, err)
			if clientCanceled {
				markSpanTerminal(rootSpan, observability.StreamOutcomeCancelled, "")
				cfg.Logger.Info("gateway request cancelled during rpc",
					"request_id", reqID,
					"instance_id", instanceID,
					"outcome", "cancelled",
				)
				return
			}
			markSpanAPIError(rootSpan, mappedErr)
			cfg.Logger.Warn("gateway worker rpc failed",
				"request_id", reqID,
				"instance_id", instanceID,
				"http_status", mappedErr.Status,
				"error_code", mappedErr.Code,
				"grpc_code", status.Code(err).String(),
			)
			writeAPIError(c, mappedErr)
			if reason, ok := workerRejectionReason(mappedErr, err); ok {
				observeGatewayRejection(c, reason)
			}
			return
		}

		// 阶段 5：将内部 GenerateResponse 转换回对外 HTTP JSON 响应（恢复配置别名、null content 与可选 usage）。
		httpResp, apiErr := FromGenerateResponse(reqID, parsed.Pool.ModelAlias, pbResp)
		if apiErr != nil {
			markSpanAPIError(rootSpan, *apiErr)
			cfg.Logger.Warn("gateway invalid upstream response",
				"request_id", reqID,
				"error_code", apiErr.Code,
			)
			writeAPIError(c, *apiErr)
			return
		}

		markSpanTerminal(rootSpan, observability.StreamOutcomeCompleted, "")
		c.JSON(http.StatusOK, httpResp)
	}
}

func extractBearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return "", false
	}
	token := header[len(prefix):]
	if token == "" || strings.ContainsAny(token, " \t\r\n,") {
		return "", false
	}
	return token, true
}

func writeAPIError(c *gin.Context, apiErr APIError) {
	c.JSON(apiErr.Status, apiErr.Response())
}

// observeGatewayRejection 记录一次已确认的入口校验/鉴权/限流、调度准入或 Worker 准入拒绝。
// 仅由明确的拒绝判定分支调用：客户端取消、排队/请求超时、上游执行失败与内部错误不得计入，
// 避免把所有 JSON 错误无条件当作拒绝。每个请求至多调用一次。
func observeGatewayRejection(c *gin.Context, reason string) {
	if !c.GetBool(ctxKeyMetricsRoute) {
		return
	}
	v, ok := c.Get(ctxKeyMetricsObj)
	if !ok {
		return
	}
	gm, ok := v.(*observability.GatewayMetrics)
	if !ok || gm == nil {
		return
	}
	pool, _ := c.Get(ctxKeyMetricsPool)
	poolStr, _ := pool.(string)
	gm.ObserveRejection(poolStr, reason)
}

// isSchedulerRejection 判断调度器错误是否属于准入拒绝。
// 队列满、容量满、无可用实例与停机停止准入属于拒绝；排队/请求超时是超时过期，
// 未知调度错误属于内部错误，均不记入 rejected_total。
func isSchedulerRejection(err error) bool {
	switch {
	case errors.Is(err, scheduler.ErrQueueFull),
		errors.Is(err, scheduler.ErrCapacityFull),
		errors.Is(err, scheduler.ErrNoAvailableBackend),
		errors.Is(err, scheduler.ErrClosed):
		return true
	default:
		return false
	}
}

// inferenceMetricsMiddleware 作为全局中间件仅对推理业务路由 /v1/chat/completions 结算指标，
// /healthz、404/405 与 /metrics 不纳入。它绝不包装 ResponseWriter
// （完整保留底层 FlushError、Unwrap 与 SetWriteDeadline），且在 Recovery 外层退出时唯一结算一次 requests_total。
func inferenceMetricsMiddleware(m *observability.GatewayMetrics) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.FullPath() != "/v1/chat/completions" {
			c.Next()
			return
		}
		c.Set(ctxKeyMetricsRoute, true)
		c.Set(ctxKeyMetricsPool, "unknown")
		c.Set(ctxKeyMetricsOp, "unknown")
		if m != nil {
			c.Set(ctxKeyMetricsObj, m)
		}
		defer func() {
			if m == nil {
				return
			}
			pool, _ := c.Get(ctxKeyMetricsPool)
			poolStr, _ := pool.(string)
			op, _ := c.Get(ctxKeyMetricsOp)
			opStr, _ := op.(string)
			statusClass := "unknown"
			if !c.Writer.Written() && errors.Is(c.Request.Context().Err(), context.Canceled) {
				statusClass = "cancelled"
			} else {
				code := c.Writer.Status()
				switch {
				case code >= 200 && code < 300:
					statusClass = "2xx"
				case code >= 400 && code < 500:
					statusClass = "4xx"
				case code >= 500:
					statusClass = "5xx"
				}
			}
			m.ObserveRequest(poolStr, opStr, statusClass)
		}()
		c.Next()
	}
}

// markSpanTerminal 为 Span 记录受控终态与可选有限错误码，仅对非 completed 标记 Error Status。
// 调用方只允许传入已定义 outcome 与 APIError.Code，禁止写入原始错误正文、请求内容或模型输出。
func markSpanTerminal(span trace.Span, outcome, errorCode string) {
	if span == nil {
		return
	}
	attrs := []attribute.KeyValue{attribute.String("outcome", outcome)}
	if errorCode != "" {
		attrs = append(attrs, attribute.String("error_code", errorCode))
	}
	span.SetAttributes(attrs...)
	if outcome == observability.StreamOutcomeCompleted {
		return
	}
	desc := errorCode
	if desc == "" {
		desc = outcome
	}
	span.SetStatus(otelcodes.Error, desc)
}

// markSpanAPIError 将受控 APIError 映射为 Span 终态：504 归类 expired，其余失败归类 failed。
func markSpanAPIError(span trace.Span, apiErr APIError) {
	outcome := observability.StreamOutcomeFailed
	if apiErr.Status == http.StatusGatewayTimeout {
		outcome = observability.StreamOutcomeExpired
	}
	markSpanTerminal(span, outcome, apiErr.Code)
}

func queueWaitOutcome(err error) string {
	switch {
	case err == nil:
		return "dispatched"
	case errors.Is(err, scheduler.ErrQueueTimeout):
		return "queue_timeout"
	case errors.Is(err, scheduler.ErrRequestTimeout):
		return "request_timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, scheduler.ErrClosed):
		return "shutting_down"
	case errors.Is(err, scheduler.ErrNoAvailableBackend):
		return "unavailable"
	default:
		return "error"
	}
}

// closeHTTP1Conn 在 HTTP/1.x 连接上设置 Connection: close 并立即过期底层读截止时间，
// 严禁向 HTTP/2+ 响应写入连接级头（RFC 9113）。
//
// 为什么除了 Connection: close 还必须立即过期 ReadDeadline：
//
//	Go 标准库 net/http（server.go finishRequest + transfer.go body.Close）即使在设置了
//	Connection: close（w.closeAfterReply == true）后，仍会在刷出响应之后调用 w.reqBody.Close()；
//	当剩余请求体 <= 256 KiB 或为 chunked 时，body.Close() 仍会执行 io.CopyN(io.Discard, ..., 256KiB+1)。
//	若慢客户端暂不发送剩余字节且未关闭连接，服务端连接协程会卡死在 finishRequest 中无法收尾。
//	通过 http.ResponseController.SetReadDeadline(time.Now()) 仅过期读方向（不影响写回错误响应），
//	可使 finishRequest 内的 body.Close() 立即返回 os.ErrDeadlineExceeded，随后经 net/http
//	有界的 closeWriteAndWait（默认 500ms rstAvoidanceDelay）可靠关闭连接并退出服务协程。
func closeHTTP1Conn(c *gin.Context) {
	if c.Request == nil || c.Request.ProtoMajor >= 2 {
		return
	}
	c.Header("Connection", "close")
	rc := http.NewResponseController(c.Writer)
	_ = rc.SetReadDeadline(time.Now())
}

// closeHTTP1ConnIfUnreadBody 在 HTTP/1.x 提前拒绝路径检测到存在未消费请求体时，
// 关闭连接并过期读截止时间（避免客户端响应被阻塞与服务端连接协程在 finishRequest 中挂起）。
//
// 复用取舍：
//   - 仅当 HTTP/1.x 请求携带未消费请求体（ContentLength != 0 或存在 TransferEncoding）时触发；
//   - 无请求体请求（如 GET /healthz、GET 404/405）及已读完正文的正常业务请求完全保持 Keep-Alive 复用。
func closeHTTP1ConnIfUnreadBody(c *gin.Context) {
	if c.Request == nil || c.Request.ProtoMajor >= 2 {
		return
	}
	if c.Request.Body == nil || c.Request.Body == http.NoBody {
		return
	}
	if c.Request.ContentLength != 0 || len(c.Request.TransferEncoding) > 0 {
		closeHTTP1Conn(c)
	}
}

func requestIDFromContext(c *gin.Context) string {
	if v, ok := c.Get(ctxKeyRequestID); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func entryTimeFromContext(c *gin.Context, nowFn func() time.Time) time.Time {
	if v, ok := c.Get(ctxKeyEntryTime); ok {
		if t, ok := v.(time.Time); ok {
			return t
		}
	}
	return nowFn()
}

func entryDeadlineFromContext(c *gin.Context, fallback time.Duration, nowFn func() time.Time) time.Time {
	if v, ok := c.Get(ctxKeyEntryDeadline); ok {
		if t, ok := v.(time.Time); ok {
			return t
		}
	}
	return nowFn().Add(fallback)
}

func newRequestID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return "req-" + hex.EncodeToString(raw[:])
	}
	seq := fallbackReqSeq.Add(1)
	return fmt.Sprintf("req-fallback-%d-%d", time.Now().UnixNano(), seq)
}
