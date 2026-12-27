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
	"google.golang.org/grpc/status"
)

const (
	// HeaderRequestID 为所有 Gateway HTTP 响应携带的内部唯一请求标识头。
	HeaderRequestID = "X-Request-ID"

	ctxKeyRequestID     = "infergate.request_id"
	ctxKeyEntryDeadline = "infergate.entry_deadline"
	ctxKeyIdentity      = "infergate.client_identity"
)

// ClientIdentity 描述静态 Bearer 鉴权后绑定的调用方身份与默认优先级。
// A4 仅实现单个静态密钥到普通优先级的映射，为后续 C 阶段多密钥优先级调度保留演进边界。
type ClientIdentity struct {
	ID       string
	Priority string
}

// UnaryWorkerClient 抽象非流式推理 RPC 客户端，便于单元测试注入可控桩与同步信号，
// 生产环境由 internal/workerclient.Client 实现并复用单个 grpc.ClientConn。
type UnaryWorkerClient interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

// RouterConfig 装配 Gateway Gin HTTP 路由所需的依赖与静态池配置。
type RouterConfig struct {
	ServiceName    string
	APIKey         string
	Pool           StaticPoolConfig
	RequestTimeout time.Duration
	Limiter        *HandlerLimiter
	WorkerClient   UnaryWorkerClient
	Logger         *slog.Logger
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
//     - GET /healthz 注册在业务组之外，完全不受静态 Bearer 鉴权与入口 Handler 名额满载影响。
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
	if cfg.WorkerClient == nil {
		return nil, errors.New("gateway: worker client is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	// 关闭不信任代理头的默认转发行为，避免意外依赖伪造的 X-Forwarded-* 头。
	if err := engine.SetTrustedProxies(nil); err != nil {
		return nil, fmt.Errorf("gateway: disable trusted proxies: %w", err)
	}

	engine.Use(requestIDAndEntryDeadlineMiddleware(cfg.RequestTimeout))
	engine.Use(safeRecoveryMiddleware(cfg.Logger))

	engine.NoRoute(func(c *gin.Context) {
		writeAPIError(c, APIError{
			Status:  http.StatusNotFound,
			Message: "route not found",
			Type:    "not_found_error",
			Code:    "route_not_found",
		})
	})

	// /healthz 仅表示进程存活（与 A1 契约一致），不校验 Bearer，也不消耗业务入口 Handler 名额。
	// A4 暂不提供 /readyz，避免在调度器尚未实现时伪造业务就绪状态。
	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":  "ok",
			"service": cfg.ServiceName,
		})
	})

	v1 := engine.Group("/v1")
	v1.Use(staticBearerAuthMiddleware(cfg.APIKey, cfg.Logger))
	v1.Use(entryHandlerLimitMiddleware(cfg.Limiter, cfg.Logger))
	v1.POST("/chat/completions", chatCompletionsHandler(cfg))

	return engine, nil
}

// requestIDAndEntryDeadlineMiddleware 为每个请求生成独立的网关内部 Request ID，
// 并从 HTTP 入口时刻锚定总超时截止时间。
//
// 绝不信任客户端发来的 X-Request-ID，防止日志伪造或跨请求碰撞；
// 同时把响应头提前写入，确保后续 400/401/404/413/429/5xx 均携带一致的 X-Request-ID。
func requestIDAndEntryDeadlineMiddleware(requestTimeout time.Duration) gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := newRequestID()
		c.Set(ctxKeyRequestID, reqID)
		c.Set(ctxKeyEntryDeadline, time.Now().Add(requestTimeout))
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
					writeAPIError(c, *newInternalError("internal_error", "internal server error"))
				}
				c.Abort()
			}
		}()
		c.Next()
	}
}

// staticBearerAuthMiddleware 校验 Authorization: Bearer <key>。
//
// 使用 subtle.ConstantTimeCompare 避免逐字节短路比较泄露密钥长度或前缀信息；
// 认证失败时调用 c.Abort() 并立即 return，绝不继续执行限流、读取大请求体或发起 Worker RPC，
// 也绝不把调用方密钥写入日志或透传给下游 Worker。
func staticBearerAuthMiddleware(expectedKey string, logger *slog.Logger) gin.HandlerFunc {
	expectedBytes := []byte(expectedKey)
	return func(c *gin.Context) {
		token, ok := extractBearerToken(c.GetHeader("Authorization"))
		if !ok || subtle.ConstantTimeCompare([]byte(token), expectedBytes) != 1 {
			logger.Warn("gateway authentication failed",
				"request_id", requestIDFromContext(c),
				"path", c.FullPath(),
			)
			writeAPIError(c, *newUnauthorizedError("invalid or missing bearer api key"))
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
			writeAPIError(c, *newMaxHandlersError())
			c.Abort()
			return
		}
		defer release()
		c.Next()
	}
}

func chatCompletionsHandler(cfg RouterConfig) gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := requestIDFromContext(c)
		reqCtx := c.Request.Context()

		// 阶段 1：1 MiB 请求体硬限制。
		// 对已声明超限的 Content-Length 直接快速拒绝；同时始终使用 http.MaxBytesReader 包装 Body，
		// 确保 chunked / 未知长度或合法 JSON 后方的超限尾部字节同样严格触发 413。
		if c.Request.ContentLength > MaxRequestBodyBytes {
			writeAPIError(c, *newRequestTooLargeError())
			return
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, MaxRequestBodyBytes)

		// 阶段 2：严格解码外部 JSON、校验参数、映射静态模型别名并一次性解析 max_tokens。
		pbReq, apiErr := DecodeAndConvertRequest(c.Request.Body, reqID, cfg.Pool)
		if apiErr != nil {
			if errors.Is(reqCtx.Err(), context.Canceled) {
				cfg.Logger.Info("gateway request cancelled while reading body",
					"request_id", reqID,
					"outcome", "cancelled",
				)
				return
			}
			writeAPIError(c, *apiErr)
			return
		}

		// 阶段 3：从 HTTP Request Context 派生 RPC Context，并沿用入口锚定的总截止时间。
		// context.WithDeadline 会自动取 reqCtx 已有 deadline 与 entryDeadline 中更早的一个，
		// 且绝不使用 context.Background 切断取消传播：当 HTTP 客户端断开连接时，
		// reqCtx 取消会立即传递到 rpcCtx，从而向 Worker 发送 gRPC CANCEL 帧触发执行器退出。
		entryDeadline := entryDeadlineFromContext(c, cfg.RequestTimeout)
		rpcCtx, cancel := context.WithDeadline(reqCtx, entryDeadline)
		defer cancel()

		if err := rpcCtx.Err(); err != nil {
			mappedErr, clientCanceled := MapGRPCError(reqCtx, rpcCtx, err)
			if clientCanceled {
				cfg.Logger.Info("gateway request cancelled before rpc",
					"request_id", reqID,
					"outcome", "cancelled",
				)
				return
			}
			writeAPIError(c, mappedErr)
			return
		}

		// 阶段 4：通过复用的共享 ClientConn 调用 Worker Generate Unary RPC。
		pbResp, err := cfg.WorkerClient.Generate(rpcCtx, pbReq)
		if err != nil {
			mappedErr, clientCanceled := MapGRPCError(reqCtx, rpcCtx, err)
			if clientCanceled {
				cfg.Logger.Info("gateway request cancelled during rpc",
					"request_id", reqID,
					"outcome", "cancelled",
				)
				return
			}
			cfg.Logger.Warn("gateway worker rpc failed",
				"request_id", reqID,
				"http_status", mappedErr.Status,
				"error_code", mappedErr.Code,
				"grpc_code", status.Code(err).String(),
			)
			writeAPIError(c, mappedErr)
			return
		}

		// 阶段 5：将内部 GenerateResponse 转换回对外 HTTP JSON 响应（恢复配置别名、null content 与可选 usage）。
		httpResp, apiErr := FromGenerateResponse(reqID, cfg.Pool.ModelAlias, pbResp)
		if apiErr != nil {
			cfg.Logger.Warn("gateway invalid upstream response",
				"request_id", reqID,
				"error_code", apiErr.Code,
			)
			writeAPIError(c, *apiErr)
			return
		}

		c.JSON(http.StatusOK, httpResp)
	}
}

func extractBearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return "", false
	}
	token := header[len(prefix):]
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return "", false
	}
	return token, true
}

func writeAPIError(c *gin.Context, apiErr APIError) {
	c.JSON(apiErr.Status, apiErr.Response())
}

func requestIDFromContext(c *gin.Context) string {
	if v, ok := c.Get(ctxKeyRequestID); ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func entryDeadlineFromContext(c *gin.Context, fallback time.Duration) time.Time {
	if v, ok := c.Get(ctxKeyEntryDeadline); ok {
		if t, ok := v.(time.Time); ok {
			return t
		}
	}
	return time.Now().Add(fallback)
}

func newRequestID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return "req-" + hex.EncodeToString(raw[:])
	}
	seq := fallbackReqSeq.Add(1)
	return fmt.Sprintf("req-fallback-%d-%d", time.Now().UnixNano(), seq)
}
