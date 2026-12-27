// Command gateway 启动 InferGate 的 Gateway 独立进程。
//
// A4 阶段职责边界：
//   - 从环境变量加载并校验 Gateway 启动配置（监听地址、入口 Handler 上限、静态 Bearer 密钥、
//     单个静态 Worker 地址、静态模型别名映射、max_tokens 边界与请求总超时）。
//   - 使用 gin.New() 挂载 GET /healthz（存活检查）与 POST /v1/chat/completions（非流式 Unary 推理），
//     复用 internal/httpserver.Serve 管理 HTTP 监听与优雅停机，不伪造 /readyz 就绪状态。
//   - 在 Gateway 进程生命周期内复用单个 workerclient.Client（共享 grpc.ClientConn），
//     不依赖 Worker 先行在线即可启动；收到 SIGINT/SIGTERM 后先停止接收并排空在途 HTTP 请求，
//     待 httpserver.Serve 返回后再关闭共享 ClientConn。
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
)

const serviceName = "gateway"

// closableWorkerClient 约束 Gateway 生命周期管理的推理客户端：除执行 Generate 外，
// 必须在 HTTP 停机排空完成后关闭底层共享 ClientConn。
type closableWorkerClient interface {
	gateway.UnaryWorkerClient
	io.Closer
}

// main 通过 runMain 返回退出码后再调用 os.Exit，
// 确保 signal.NotifyContext 的 stop 等 defer 清理在进程退出前一定执行，不被 os.Exit 跳过。
func main() {
	os.Exit(runMain())
}

func runMain() int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, httpserver.DefaultShutdownTimeout); err != nil {
		logger.Error("gateway exited with error", "err", err)
		return 1
	}
	return 0
}

// run 装配 Gateway 的配置、共享 Worker gRPC 客户端、Gin 路由、TCP 监听与优雅停机生命周期。
// 任一阶段失败都返回非 nil 错误，由 runMain 记录结构化日志并转换为非零退出码。
func run(ctx context.Context, logger *slog.Logger, shutdownTimeout time.Duration) error {
	// 阶段 1：加载并校验配置。校验失败时不打印完整配置或密钥原文，只透出出错字段名和原因。
	cfg, err := config.LoadGateway()
	if err != nil {
		return fmt.Errorf("load gateway config: %w", err)
	}

	// 阶段 2：创建可复用的 Worker gRPC Client（延迟建连，不要求 Worker 已在线）。
	workerClient, err := workerclient.New(cfg.WorkerAddr)
	if err != nil {
		return fmt.Errorf("init worker client: %w", err)
	}
	// 兜底保证配置/路由初始化或监听失败时及时关闭共享 ClientConn；
	// 正常退出时下方的显式 Close 会在 HTTP 排空后先执行，workerClient.Close 具备幂等性。
	defer func() { _ = workerClient.Close() }()

	// 阶段 3：同步绑定 TCP 监听端口。
	// 先显式 net.Listen 再移交 httpserver.Serve，可在端口被占用时立即同步失败。
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen gateway http on %s: %w", cfg.HTTPAddr, err)
	}

	return serveGateway(ctx, cfg, workerClient, ln, logger, shutdownTimeout)
}

// serveGateway 装配 Gin Router 并协调“先停派排空 HTTP、再关闭共享 ClientConn”的停机顺序。
//
// 为什么必须先等 httpserver.Serve 返回再关闭 workerClient：
//
//	收到 SIGTERM 时，httpserver.Serve 会先停止接受新连接并给在途 HTTP 请求有限时间排空；
//	这些在途请求仍在通过共享 grpc.ClientConn 等待 Worker Generate 返回。
//	若提前关闭 ClientConn，会把原本可以在排空窗口内正常完成的在途推理强行中断；
//	若排空超时，httpserver.Serve 会先取消剩余请求的 BaseContext（传递到 RPC）并强制关闭 HTTP 连接，
//	随后在此安全关闭共享 ClientConn，避免连接泄漏。
func serveGateway(
	ctx context.Context,
	cfg config.GatewayConfig,
	workerClient closableWorkerClient,
	ln net.Listener,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
) error {
	limiter, err := gateway.NewHandlerLimiter(cfg.MaxHandlers)
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("init handler limiter: %w", err)
	}

	router, err := gateway.NewRouter(gateway.RouterConfig{
		ServiceName: serviceName,
		APIKey:      cfg.APIKey,
		Pool: gateway.StaticPoolConfig{
			ModelAlias:       cfg.ModelAlias,
			UpstreamModel:    cfg.UpstreamModel,
			DefaultMaxTokens: cfg.DefaultMaxTokens,
			MaxOutputTokens:  cfg.MaxOutputTokens,
		},
		RequestTimeout: cfg.RequestTimeout,
		Limiter:        limiter,
		WorkerClient:   workerClient,
		Logger:         logger,
	})
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("init gateway router: %w", err)
	}

	// 启动日志仅记录脱敏后的运行参数，严禁打印 cfg.APIKey 或整个 cfg 结构体。
	logger.Info("gateway listening",
		"service", serviceName,
		"addr", ln.Addr().String(),
		"worker_addr", cfg.WorkerAddr,
		"model_alias", cfg.ModelAlias,
		"upstream_model", cfg.UpstreamModel,
		"max_handlers", cfg.MaxHandlers,
		"default_max_tokens", cfg.DefaultMaxTokens,
		"max_output_tokens", cfg.MaxOutputTokens,
		"request_timeout", cfg.RequestTimeout.String(),
	)

	serveErr := httpserver.Serve(ctx, ln, router, logger, shutdownTimeout)

	// HTTP 已停止监听并完成排空（或超时强停）后，再关闭复用的 Worker gRPC ClientConn。
	if closeErr := workerClient.Close(); closeErr != nil {
		logger.Warn("close worker client conn failed", "err", closeErr)
	}

	return serveErr
}
