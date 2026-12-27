// Command gateway 启动 InferGate 的 Gateway 独立进程。
//
// A1 阶段职责边界：
//   - 从环境变量加载并校验 Gateway 启动配置（监听地址与入口 Handler 容量上限）。
//   - 在独立 HTTP 监听端口提供 GET /healthz 进程存活检查，不伪造 /readyz 就绪状态，
//     也不提前引入推理路由、调度器或 gRPC 客户端。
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

const serviceName = "gateway"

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

// run 装配 Gateway 的配置、TCP 监听与 HTTP 服务生命周期。
// 任一阶段失败都返回非 nil 错误，由 runMain 记录结构化日志并转换为非零退出码。
func run(ctx context.Context, logger *slog.Logger, shutdownTimeout time.Duration) error {
	// 阶段 1：加载并校验配置。校验失败时不打印完整配置，只透出出错字段名和原因。
	cfg, err := config.LoadGateway()
	if err != nil {
		return fmt.Errorf("load gateway config: %w", err)
	}

	// 阶段 2：同步绑定 TCP 监听端口。
	// 先显式 net.Listen 再把 listener 移交给 httpserver.Serve，可在端口被占用或地址不可绑定时
	// 立即同步返回失败，避免后台 goroutine 启动竞态，也能确认套接字已进入监听状态。
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen gateway http on %s: %w", cfg.HTTPAddr, err)
	}

	logger.Info("gateway listening",
		"service", serviceName,
		"addr", ln.Addr().String(),
		"max_handlers", cfg.MaxHandlers,
	)

	// 阶段 3：启动 HTTP 服务并协调信号停机。
	return httpserver.Serve(ctx, ln, httpserver.NewHealthMux(serviceName), logger, shutdownTimeout)
}
