// Command worker 启动 InferGate 的 Worker 独立进程。
//
// A3 阶段职责边界：
//   - 加载并校验 Worker 配置（管理 HTTP 地址、gRPC 地址、最大并发、Mock 时延、实例 ID 与停机预算）。
//   - 同时运行管理 HTTP（GET /healthz，默认 :9091）与内部 gRPC 服务（Generate、GetStatus 及标准
//     grpc.health.v1.Health，默认 :50051）；仅做非阻塞本地并发准入，绝不维护第二层等待队列。
//   - 监听 SIGINT / SIGTERM：先停新准入并置 gRPC Health 为 NOT_SERVING，再在共享停机预算内协调
//     HTTP Shutdown 与 gRPC GracefulStop；超时触发 grpc.Server.Stop 并强制取消剩余执行器，
//     等待全部 goroutine 回收后返回准确退出码（正常排空返回 0，配置/监听/强停超时返回 1）。
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/grpcserver"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	serviceName            = "worker"
	forceDrainWaitDeadline = 2 * time.Second
)

// main 通过 runMain 返回退出码后再调用 os.Exit，
// 确保 signal.NotifyContext 的 stop 等 defer 清理在进程退出前一定执行，不被 os.Exit 跳过。
func main() {
	os.Exit(runMain())
}

func runMain() int {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger); err != nil {
		logger.Error("worker exited with error", "err", err)
		return 1
	}
	return 0
}

// run 装配 Worker 的配置、准入控制、Mock 执行器、双端口监听与双服务生命周期。
// 任一监听失败时立即关闭另一已成功绑定的 Listener，防止端口泄漏。
func run(ctx context.Context, logger *slog.Logger) error {
	// 阶段 1：加载并校验配置（仅报出错字段，不打印完整配置）。
	cfg, err := config.LoadWorker()
	if err != nil {
		return fmt.Errorf("load worker config: %w", err)
	}

	adm, err := worker.NewAdmission(cfg.MaxConcurrency)
	if err != nil {
		return fmt.Errorf("init worker admission: %w", err)
	}

	exec, err := backend.NewMockExecutor(cfg.MockDelay)
	if err != nil {
		return fmt.Errorf("init worker mock executor: %w", err)
	}

	// 阶段 2：同步绑定管理 HTTP 与内部 gRPC 两个 TCP 端口。
	// 若第二个端口绑定失败，必须立即释放第一个已绑定的 Listener。
	adminLn, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen worker admin http on %s: %w", cfg.AdminAddr, err)
	}

	grpcLn, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		_ = adminLn.Close()
		return fmt.Errorf("listen worker grpc on %s: %w", cfg.GRPCAddr, err)
	}

	logger.Info("worker listening",
		"service", serviceName,
		"worker_id", cfg.WorkerID,
		"admin_addr", adminLn.Addr().String(),
		"grpc_addr", grpcLn.Addr().String(),
		"max_concurrency", cfg.MaxConcurrency,
		"mock_delay", cfg.MockDelay.String(),
		"shutdown_timeout", cfg.ShutdownTimeout.String(),
	)

	// 阶段 3：同时运行管理 HTTP 与 gRPC 服务，并协调异常退出与优雅停机。
	return serveDual(ctx, adminLn, grpcLn, cfg, adm, exec, logger)
}

// serveDual 协调管理 HTTP Server 与内部 gRPC Server 的并发运行与统一停机。
//
// 为什么两个服务必须协调退出：
//   - 若运行期任一关键 Server 意外退出，必须立即触发另一端停机，禁止出现半残存活状态；
//   - 收到 SIGINT/SIGTERM 时按以下顺序停机：
//     1. adm.BeginDrain() 拒绝新准入，但不中断排空窗口内可完成的在途推理；
//     2. healthSrv.Shutdown() 将 "" 与 inference.v1.InferenceService 置为 NOT_SERVING；
//     3. 以共享的 shutdownCtx 并发执行 HTTP Shutdown 与 gRPC GracefulStop；
//     4. 为什么 GracefulStop 必须有超时保护：grpc.Server.GracefulStop 会无限等待慢 RPC 完成，
//     若不设上界进程会永久卡死；超过预算后取消 forceStopCtx 并调用 grpc.Server.Stop，
//     随后有限等待 adm.WaitDrained 确认执行器实际退出归还名额，再等待所有后台 goroutine 结束。
func serveDual(
	ctx context.Context,
	adminLn net.Listener,
	grpcLn net.Listener,
	cfg config.WorkerConfig,
	adm *worker.Admission,
	exec worker.UnaryExecutor,
	logger *slog.Logger,
) error {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	adminAddr := adminLn.Addr().String()
	grpcAddr := grpcLn.Addr().String()

	// forceStopCtx 仅在优雅停机超时触发强停时取消，保证正常 SIGTERM 期间在途推理不被提前打断。
	forceStopCtx, cancelForceStop := context.WithCancel(context.Background())
	defer cancelForceStop()

	infSrv, err := grpcserver.NewInferenceServer(
		cfg.WorkerID,
		adm,
		exec,
		grpcserver.WithForceStopContext(forceStopCtx),
	)
	if err != nil {
		_ = adminLn.Close()
		_ = grpcLn.Close()
		return fmt.Errorf("init inference grpc server: %w", err)
	}

	grpcSrv := grpc.NewServer()
	inferencev1.RegisterInferenceServiceServer(grpcSrv, infSrv)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(grpcserver.InferenceServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)

	httpReqCtx, cancelHTTPReqs := context.WithCancel(context.Background())
	defer cancelHTTPReqs()

	httpSrv := &http.Server{
		Handler:           httpserver.NewHealthMux(serviceName),
		ReadHeaderTimeout: httpserver.DefaultReadHeaderTimeout,
		IdleTimeout:       httpserver.DefaultIdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return httpReqCtx },
	}

	// 两个服务 goroutine 各自向缓冲为 1 的 channel 发送唯一结果，主流程在每条路径都会等待它们退出。
	httpErrCh := make(chan error, 1)
	grpcErrCh := make(chan error, 1)

	// 管理 HTTP 服务 goroutine：在 httpSrv.Shutdown/Close 或底层监听错误时退出。
	go func() {
		err := httpSrv.Serve(adminLn)
		if errors.Is(err, http.ErrServerClosed) {
			httpErrCh <- nil
			return
		}
		httpErrCh <- err
	}()

	// 内部 gRPC 服务 goroutine：在 grpcSrv.GracefulStop/Stop 或底层监听错误时退出。
	go func() {
		err := grpcSrv.Serve(grpcLn)
		if errors.Is(err, grpc.ErrServerStopped) {
			grpcErrCh <- nil
			return
		}
		grpcErrCh <- err
	}()

	var triggerErr error
	var httpExited, grpcExited bool

	select {
	case err := <-httpErrCh:
		httpExited = true
		if err != nil {
			triggerErr = fmt.Errorf("worker admin http server failed: %w", err)
		} else {
			triggerErr = errors.New("worker admin http server exited unexpectedly")
		}
		logger.Error("worker admin http exited unexpectedly, shutting down grpc server", "err", triggerErr)
	case err := <-grpcErrCh:
		grpcExited = true
		if err != nil {
			triggerErr = fmt.Errorf("worker grpc server failed: %w", err)
		} else {
			triggerErr = errors.New("worker grpc server exited unexpectedly")
		}
		logger.Error("worker grpc server exited unexpectedly, shutting down admin http server", "err", triggerErr)
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining worker servers",
			"admin_addr", adminAddr,
			"grpc_addr", grpcAddr,
		)
	}

	// 停机步骤 1 & 2：先停新准入，再将标准 gRPC Health 全部置为 NOT_SERVING。
	adm.BeginDrain()
	healthSrv.Shutdown()

	// 停机步骤 3：基于 context.Background 创建共享的限时排空上下文，不能复用已取消的信号 ctx。
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	// 并发排空管理 HTTP 与内部 gRPC，避免一端耗时挤占另一端的停机预算。
	httpShutdownErrCh := make(chan error, 1)
	if !httpExited {
		// HTTP 停机 goroutine：受 shutdownCtx 约束，超时则取消请求并强制关闭连接。
		go func() {
			if err := httpSrv.Shutdown(shutdownCtx); err != nil {
				cancelHTTPReqs()
				closeErr := httpSrv.Close()
				httpShutdownErrCh <- fmt.Errorf("shutdown worker admin http: %w", errors.Join(err, closeErr))
				return
			}
			httpShutdownErrCh <- nil
		}()
	} else {
		httpShutdownErrCh <- nil
	}

	var grpcShutdownErr error
	if !grpcExited {
		grpcGracefulDone := make(chan struct{})
		// gRPC 优雅停机 goroutine：等待在途 RPC 完成；若超时由主流程调用 grpcSrv.Stop 解除阻塞并退出。
		go func() {
			defer close(grpcGracefulDone)
			grpcSrv.GracefulStop()
		}()

		select {
		case <-grpcGracefulDone:
		case <-shutdownCtx.Done():
			// 超过共享停机期限：必须强制终止 gRPC 连接并取消执行器上下文。
			// 注意 grpcSrv.Stop() 立即返回而不等待 Handler 退出，因此随后再等待 adm.WaitDrained
			// 确认执行器实际退出并归还本地名额，并等待 grpcGracefulDone 回收停机协程。
			logger.Warn("worker grpc graceful stop timed out, forcing stop",
				"grpc_addr", grpcAddr,
				"shutdown_timeout", cfg.ShutdownTimeout.String(),
			)
			grpcShutdownErr = fmt.Errorf("grpc graceful stop timed out: %w", shutdownCtx.Err())
			cancelForceStop()
			grpcSrv.Stop()

			drainWaitCtx, cancelDrainWait := context.WithTimeout(context.Background(), forceDrainWaitDeadline)
			if waitErr := adm.WaitDrained(drainWaitCtx); waitErr != nil {
				grpcShutdownErr = errors.Join(grpcShutdownErr, fmt.Errorf("wait executors drained after forced stop: %w", waitErr))
			}
			cancelDrainWait()
			<-grpcGracefulDone
		}
	}

	httpShutdownErr := <-httpShutdownErrCh

	var httpServeErr, grpcServeErr error
	if !httpExited {
		httpServeErr = <-httpErrCh
	}
	if !grpcExited {
		grpcServeErr = <-grpcErrCh
	}

	if err := errors.Join(triggerErr, httpShutdownErr, grpcShutdownErr, httpServeErr, grpcServeErr); err != nil {
		return err
	}

	logger.Info("worker stopped cleanly", "admin_addr", adminAddr, "grpc_addr", grpcAddr)
	return nil
}
