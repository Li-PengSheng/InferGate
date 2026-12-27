// Command worker 启动 InferGate 的 Worker 独立进程。
//
// A1 阶段职责边界：
//   - 从环境变量加载并校验 Worker 启动配置（管理 HTTP 地址、gRPC 地址及单实例并发上限）。
//   - A1 仅校验 gRPC 地址格式与端口冲突而不启动 gRPC 监听（gRPC 服务在 A3 引入）。
//   - 在管理 HTTP 端口提供 GET /healthz 进程存活检查，不伪造 /readyz 就绪状态，
//     也不提前引入 Mock/Ollama 执行器或并发限流逻辑。
//   - 监听 SIGINT / SIGTERM 信号，通过 internal/httpserver 执行有限时间排空并等待退出后
//     返回退出码 0；任何配置错误、端口监听失败或停机超时均返回非零退出码。
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
)

const serviceName = "worker"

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
		logger.Error("worker exited with error", "err", err)
		return 1
	}
	return 0
}

// run 装配 Worker 的配置、管理 HTTP TCP 监听与生命周期。
// 任一阶段失败都返回非 nil 错误，由 runMain 记录结构化日志并转换为非零退出码。
func run(ctx context.Context, logger *slog.Logger, shutdownTimeout time.Duration) error {
	// 阶段 1：加载并校验配置（含 AdminAddr、GRPCAddr 冲突检查与 MaxConcurrency 正整数校验）。
	cfg, err := config.LoadWorker()
	if err != nil {
		return fmt.Errorf("load worker config: %w", err)
	}

	// 阶段 2：同步绑定管理 HTTP TCP 端口。
	// A1 阶段按契约仅监听管理 HTTP，gRPC 地址已在阶段 1 完成校验，留待 A3 启动监听。
	ln, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen worker admin http on %s: %w", cfg.AdminAddr, err)
	}

	logger.Info("worker admin http listening",
		"service", serviceName,
		"admin_addr", ln.Addr().String(),
		"grpc_addr_validated", cfg.GRPCAddr,
		"max_concurrency", cfg.MaxConcurrency,
	)

	// 阶段 3：启动管理 HTTP 服务并协调信号停机。
	return httpserver.Serve(ctx, ln, httpserver.NewHealthMux(serviceName), logger, shutdownTimeout)
}
