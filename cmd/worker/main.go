// Command worker 启动 InferGate 的 Worker 独立进程。
//
// 职责边界：
//   - 加载并校验 Worker 配置（管理 HTTP 地址、gRPC 地址、最大并发、Mock 时延、后端与 Ollama 选项、
//     可选 GPU 显存保护、OTel、本地 pprof、实例 ID 与停机预算）。
//   - 同时运行管理 HTTP（GET /healthz、/readyz、/metrics 与仅接受回环 RemoteAddr 的幂等 GET /drain，
//     默认 :9091）与内部 gRPC 服务（Generate、GenerateStream、GetStatus 及标准
//     grpc.health.v1.Health，默认 :50051）；仅做非阻塞本地并发准入，绝不维护第二层等待队列。
//   - `worker drain` 子命令供 Kubernetes exec preStop 在容器内通过回环管理端口触发排空并立即退出。
//   - 监听 SIGINT / SIGTERM 或任一服务运行期故障：先停新准入并置 gRPC Health 为 NOT_SERVING，
//     在共享优雅排空预算（ShutdownTimeout）内并发排空管理 HTTP 与 gRPC；超时进入有限的强制回收预算
//     （forceReclaimTimeout，取消执行器并调用 grpc.Server.Stop）。这两阶段预算只约束管理 HTTP 与
//     内部 gRPC 服务停机；服务退出后还需等待 pprof 关闭，GPU 采样器与 Tracing
//     分别使用独立的超时预算完成清理，不承诺整个 Worker 进程有严格固定的退出时间上界。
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
	"github.com/Li-PengSheng/InferGate/internal/gpuguard"
	"github.com/Li-PengSheng/InferGate/internal/grpcserver"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	serviceName = "worker"
	// defaultForceReclaimTimeout 是管理 HTTP 与内部 gRPC 优雅排空超时后触发强停、
	// 等待执行器响应取消与服务协程回收的强制回收预算；与 cfg.ShutdownTimeout 分别约束这两个服务停机的两个阶段。
	// 进程退出还包含等待 pprof 关闭，以及 GPU Sampler 与 Tracing 各自独立超时预算的清理；
	// 不能把这些阶段之和视为整个进程严格固定的退出上界。
	defaultForceReclaimTimeout = 2 * time.Second
)

// main 通过 runMain 返回退出码后再调用 os.Exit，
// 确保 signal.NotifyContext 的 stop 等 defer 清理在进程退出前一定执行，不被 os.Exit 跳过。
func main() {
	// `worker drain` 是 preStop/运维使用的本地回环排空子命令；其余参数启动常驻 Worker。
	if len(os.Args) > 1 && os.Args[1] == "drain" {
		os.Exit(runDrainCLI(os.Args[2:], os.Stderr))
	}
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

// run 装配 Worker 的配置、准入控制、执行器、可选 GPU 采样器、双端口监听与双服务生命周期。
// 任一监听失败时立即关闭另一已成功绑定的 Listener，防止端口泄漏。
func run(ctx context.Context, logger *slog.Logger) error {
	// 阶段 1：加载并校验配置（仅报出错字段，不打印完整配置）。
	cfg, err := config.LoadWorker()
	if err != nil {
		return fmt.Errorf("load worker config: %w", err)
	}

	return runWithConfig(ctx, cfg, gpuguard.NewReader, defaultForceReclaimTimeout, logger)
}

type gpuReaderConstructor func(mode, uuid string, logger *slog.Logger) (gpuguard.Reader, error)

func runWithConfig(
	ctx context.Context,
	cfg config.WorkerConfig,
	newGPUReader gpuReaderConstructor,
	forceReclaimTimeout time.Duration,
	logger *slog.Logger,
) error {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if forceReclaimTimeout <= 0 {
		forceReclaimTimeout = defaultForceReclaimTimeout
	}

	// 阶段 1b：初始化可选 OpenTelemetry Trace（默认关闭，不依赖 Jaeger；停机时在业务排空后以独立有界超时关闭）。
	shutdownTracing, err := observability.InitTracing(ctx, observability.TracingConfig{
		Enabled:      cfg.OTel.Enabled,
		OTLPEndpoint: cfg.OTel.OTLPEndpoint,
		ServiceName:  cfg.OTel.ServiceName,
		SampleRatio:  cfg.OTel.SampleRatio,
	})
	if err != nil {
		return fmt.Errorf("init worker tracing: %w", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), observability.DefaultTracingShutdownTimeout)
		defer cancel()
		if shutErr := shutdownTracing(shutCtx); shutErr != nil {
			logger.Warn("shutdown worker tracing failed", "err", shutErr)
		}
	}()

	var (
		admOpts    []worker.AdmissionOption
		gpuSampler *gpuguard.Sampler
		gpuLog     []any
	)
	if cfg.GPUGuardEnabled {
		guard := gpuguard.NewGuard()
		reader, err := newGPUReader(cfg.GPUReader, cfg.GPUUUID, logger)
		if err != nil {
			return fmt.Errorf("init worker gpu reader: %w", err)
		}
		sampler, err := gpuguard.NewSampler(guard, reader, gpuguard.WithSamplerLogger(logger))
		if err != nil {
			_ = reader.Close()
			return fmt.Errorf("init worker gpu sampler: %w", err)
		}
		gpuSampler = sampler
		admOpts = append(admOpts, worker.WithGPUGuard(guard))
		gpuLog = []any{
			"gpu_guard_enabled", true,
			"gpu_uuid", cfg.GPUUUID,
			"gpu_reader", cfg.GPUReader,
		}
	}

	adm, err := worker.NewAdmission(cfg.MaxConcurrency, admOpts...)
	if err != nil {
		if gpuSampler != nil {
			_ = gpuSampler.Close()
		}
		return fmt.Errorf("init worker admission: %w", err)
	}
	if gpuSampler != nil {
		// 仅在采样器尚未 Start 的启动失败路径中同步释放 Reader；
		// 一旦 Start，Reader 由采样协程独占关闭，此处绝不在 Wait 超时后再次同步阻塞。
		defer func() {
			if closeErr := gpuSampler.Close(); closeErr != nil {
				logger.Warn("close worker gpu sampler failed", "err", closeErr)
			}
		}()
	}

	var (
		exec       worker.UnaryExecutor
		closeExec  func() error
		backendLog []any
	)
	switch cfg.Backend {
	case config.WorkerBackendMock:
		mockExec, err := backend.NewMockExecutor(cfg.MockDelay)
		if err != nil {
			return fmt.Errorf("init worker mock executor: %w", err)
		}
		exec = mockExec
		backendLog = []any{"backend", cfg.Backend, "mock_delay", cfg.MockDelay.String()}
	case config.WorkerBackendOllama:
		var ollamaOpts []backend.OllamaOption
		if cfg.OllamaNumThread > 0 {
			ollamaOpts = append(ollamaOpts, backend.WithOllamaNumThread(cfg.OllamaNumThread))
		}
		ollamaExec, err := backend.NewOllamaExecutor(cfg.OllamaBaseURL, ollamaOpts...)
		if err != nil {
			return fmt.Errorf("init worker ollama executor: %w", err)
		}
		exec = ollamaExec
		closeExec = ollamaExec.Close
		backendLog = []any{"backend", cfg.Backend, "ollama_base_url", cfg.OllamaBaseURL}
		if cfg.OllamaNumThread > 0 {
			backendLog = append(backendLog, "ollama_num_thread", cfg.OllamaNumThread)
		}
	default:
		return fmt.Errorf("unsupported worker backend %q", cfg.Backend)
	}
	if closeExec != nil {
		defer func() {
			if closeErr := closeExec(); closeErr != nil {
				logger.Warn("close worker backend client failed", "err", closeErr)
			}
		}()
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

	var pprofLn net.Listener
	if cfg.PProf.Enabled {
		pprofLn, err = net.Listen("tcp", cfg.PProf.Addr)
		if err != nil {
			_ = adminLn.Close()
			_ = grpcLn.Close()
			return fmt.Errorf("listen worker pprof http on %s: %w", cfg.PProf.Addr, err)
		}
		defer func() { _ = pprofLn.Close() }()
	}

	logArgs := append([]any{
		"service", serviceName,
		"worker_id", cfg.WorkerID,
		"admin_addr", adminLn.Addr().String(),
		"grpc_addr", grpcLn.Addr().String(),
		"max_concurrency", cfg.MaxConcurrency,
		"shutdown_timeout", cfg.ShutdownTimeout.String(),
	}, backendLog...)
	logArgs = append(logArgs, gpuLog...)
	if pprofLn != nil {
		logArgs = append(logArgs, "pprof_addr", pprofLn.Addr().String())
	}
	logger.Info("worker listening", logArgs...)

	// 阶段 3：在端口监听就绪后再启动后台 GPU 采样器。
	var cancelSampler context.CancelFunc
	if gpuSampler != nil {
		var samplerCtx context.Context
		samplerCtx, cancelSampler = context.WithCancel(context.Background())
		defer cancelSampler()
		gpuSampler.Start(samplerCtx)
	}

	workerMetrics, err := buildWorkerMetrics(cfg, adm)
	if err != nil {
		return fmt.Errorf("init worker metrics: %w", err)
	}
	// 管理端口仅 Pod 内部使用：/readyz 反映是否仍可接收新请求，/drain 供 preStop 幂等触发排空；
	// 两者都复用每个进程唯一的 Admission 与 gRPC Health 实例。
	healthSrv := health.NewServer()
	adminMux := newWorkerAdminMux(adm, healthSrv, workerMetrics.Handler())

	// 可选的独立 pprof 诊断服务：仅在配置开启时启动；停机时立即关闭，
	// 不等待长时间 CPU profile 等诊断请求完成，避免拖延 Worker 业务排空与进程退出。
	serveCtx := ctx
	var (
		pprofErrCh  chan error
		cancelPProf context.CancelFunc
	)
	if pprofLn != nil {
		var cancel context.CancelFunc
		serveCtx, cancel = context.WithCancel(ctx)
		cancelPProf = cancel
		pprofErrCh = make(chan error, 1)
		go func() {
			err := httpserver.ServeDiagnostics(serveCtx, pprofLn, observability.NewPProfMux(), logger)
			if err != nil {
				cancel()
			}
			pprofErrCh <- err
		}()
	}

	// 阶段 4：同时运行管理 HTTP 与 gRPC 服务，并协调异常退出与优雅停机。
	serveErr := serveDualWithConfig(
		serveCtx,
		adminLn,
		grpcLn,
		adminMux,
		healthSrv,
		cfg,
		adm,
		exec,
		logger,
		forceReclaimTimeout,
		grpcserver.WithMetrics(workerMetrics),
	)
	if cancelPProf != nil {
		cancelPProf()
		if pprofErr := <-pprofErrCh; pprofErr != nil {
			serveErr = errors.Join(serveErr, pprofErr)
		}
	}

	// 阶段 5：双服务退出后取消采样协程并在独立有界预算内等待其退出及完成 Reader 关闭；
	// 若超时则直接返回错误退出，不再同步调用 Reader.Close()，避免重新进入无界阻塞。
	var samplerStopErr error
	if gpuSampler != nil {
		cancelSampler()
		waitCtx, cancelWait := context.WithTimeout(context.Background(), forceReclaimTimeout)
		defer cancelWait()
		if err := gpuSampler.Wait(waitCtx); err != nil {
			logger.Warn("worker gpu sampler did not exit within shutdown budget", "err", err)
			samplerStopErr = fmt.Errorf("wait worker gpu sampler exit: %w", err)
		}
	}

	return errors.Join(serveErr, samplerStopErr)
}

func serveDual(
	ctx context.Context,
	adminLn net.Listener,
	grpcLn net.Listener,
	cfg config.WorkerConfig,
	adm *worker.Admission,
	exec worker.UnaryExecutor,
	logger *slog.Logger,
) error {
	return serveDualWithConfig(
		ctx,
		adminLn,
		grpcLn,
		httpserver.NewHealthMux(serviceName),
		nil,
		cfg,
		adm,
		exec,
		logger,
		defaultForceReclaimTimeout,
	)
}

// serveDualWithConfig 协调管理 HTTP Server 与内部 gRPC Server 的并发运行与有界停机。
//
// 停机协调关键不变量：
//  1. 严格区分“Serve 接受循环已退出”与“Server 已有连接和 Handler 已清理完成”：
//     当任一 Listener 在运行期返回非临时 Accept 错误时，Serve() 虽已返回，但已建立的 TCP 连接与
//     在途请求仍可能继续运行；因此无论由信号还是由任一 Serve 失败触发停机，都必须对两个 Server
//     完整执行 Shutdown / GracefulStop 清理流程，同时避免重复读取已消费的 serveErrCh。
//  2. 区分“优雅排空预算（cfg.ShutdownTimeout）”与“强制回收预算（forceReclaimTimeout）”：
//     在 grpc-go v1.86.0 中，GracefulStop 会先排空连接再阻塞等待 handlersWG.Wait()，
//     即便并发调用 Stop() 关闭传输层，若执行器拒绝响应 Context 取消，GracefulStop 仍不会返回；
//     且 Stop() 本身也会等待 serveWG 与 conns 归零。因此强停阶段对 Stop()、adm.WaitDrained()、
//     GracefulStop() 及未退出的 Serve 协程全部施加共享的 forceCtx 上界，绝不无期限裸等。
//  3. 若强停预算耗尽仍有不合作执行器未退出，不伪造 active==0，明确记录告警日志并返回错误，
//     交由 main 执行 os.Exit(1) 由操作系统回收进程资源（Go 无法强杀单个不合作 goroutine）。
func serveDualWithConfig(
	ctx context.Context,
	adminLn net.Listener,
	grpcLn net.Listener,
	adminHandler http.Handler,
	healthSrv *health.Server,
	cfg config.WorkerConfig,
	adm *worker.Admission,
	exec worker.UnaryExecutor,
	logger *slog.Logger,
	forceReclaimTimeout time.Duration,
	serverOpts ...grpcserver.Option,
) error {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if forceReclaimTimeout <= 0 {
		forceReclaimTimeout = defaultForceReclaimTimeout
	}

	adminAddr := adminLn.Addr().String()
	grpcAddr := grpcLn.Addr().String()

	// 防御性确保函数返回时两个 Listener 必定已关闭（例如某自定义 Listener 在 Accept 出错后
	// 已被 Serve 从内部集合移除，需在此兜底保证端口立即释放）。
	defer func() {
		_ = adminLn.Close()
		_ = grpcLn.Close()
	}()

	// forceStopCtx 仅在优雅排空超时触发强停时取消，保证正常 SIGTERM 期间在途推理不被提前打断。
	forceStopCtx, cancelForceStop := context.WithCancel(context.Background())
	defer cancelForceStop()

	opts := append([]grpcserver.Option{grpcserver.WithForceStopContext(forceStopCtx)}, serverOpts...)
	infSrv, err := grpcserver.NewInferenceServer(
		cfg.WorkerID,
		adm,
		exec,
		opts...,
	)
	if err != nil {
		return fmt.Errorf("init inference grpc server: %w", err)
	}

	grpcSrv := grpc.NewServer(grpc.StatsHandler(observability.GRPCServerStatsHandler()))
	inferencev1.RegisterInferenceServiceServer(grpcSrv, infSrv)

	if healthSrv == nil {
		healthSrv = health.NewServer()
	}
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(grpcserver.InferenceServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)

	httpReqCtx, cancelHTTPReqs := context.WithCancel(context.Background())
	defer cancelHTTPReqs()

	httpSrv := &http.Server{
		Handler:           adminHandler,
		ReadHeaderTimeout: httpserver.DefaultReadHeaderTimeout,
		IdleTimeout:       httpserver.DefaultIdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return httpReqCtx },
	}

	// 两个服务 goroutine 各自向缓冲为 1 的 channel 发送唯一结果，避免写入阻塞。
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
	// httpServeConsumed / grpcServeConsumed 仅标记对应 Serve 错误通道是否已被消费，
	// 不代表该 Server 的已有连接与在途 Handler 已清理完毕。
	var httpServeConsumed, grpcServeConsumed bool

	select {
	case err := <-httpErrCh:
		httpServeConsumed = true
		if err != nil {
			triggerErr = fmt.Errorf("worker admin http server failed: %w", err)
		} else {
			triggerErr = errors.New("worker admin http server exited unexpectedly")
		}
		logger.Error("worker admin http exited unexpectedly, shutting down worker servers", "err", triggerErr)
	case err := <-grpcErrCh:
		grpcServeConsumed = true
		if err != nil {
			triggerErr = fmt.Errorf("worker grpc server failed: %w", err)
		} else {
			triggerErr = errors.New("worker grpc server exited unexpectedly")
		}
		logger.Error("worker grpc server exited unexpectedly, shutting down worker servers", "err", triggerErr)
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining worker servers",
			"admin_addr", adminAddr,
			"grpc_addr", grpcAddr,
		)
	}

	// 停机步骤 1 & 2：先停新准入，再将标准 gRPC Health 全部置为 NOT_SERVING。
	adm.BeginDrain()
	healthSrv.Shutdown()

	// 停机步骤 3：阶段 A —— 共享优雅排空（严格受同一个 shutdownCtx 截止时间约束）。
	// 管理 HTTP 与内部 gRPC 并发执行 Shutdown / GracefulStop，任一端先完成只标记自身就绪，
	// 绝不缩短另一端的优雅排空预算；仅当两端全部完成或 shutdownCtx 真正耗尽后才离开本阶段。
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	httpShutdownErrCh := make(chan error, 1)
	go func() {
		httpShutdownErrCh <- httpSrv.Shutdown(shutdownCtx)
	}()

	grpcGracefulDone := make(chan struct{})
	go func() {
		defer close(grpcGracefulDone)
		grpcSrv.GracefulStop()
	}()

	var (
		httpShutdownDone bool
		httpShutdownErr  error
		grpcDone         bool
		grpcShutdownErr  error
	)

gracefulLoop:
	for !(httpShutdownDone && grpcDone) {
		var httpCh <-chan error
		if !httpShutdownDone {
			httpCh = httpShutdownErrCh
		}
		var grpcCh <-chan struct{}
		if !grpcDone {
			grpcCh = grpcGracefulDone
		}

		select {
		case err := <-httpCh:
			httpShutdownDone = true
			if err != nil {
				httpShutdownErr = fmt.Errorf("shutdown worker admin http: %w", err)
			}
		case <-grpcCh:
			grpcDone = true
		case <-shutdownCtx.Done():
			break gracefulLoop
		}
	}

	// 停机步骤 4：阶段 B —— 有界强制回收与收尾（共享一个 forceCtx，时长为 forceReclaimTimeout）。
	//   - 若阶段 A 两端均已在优雅预算内正常退出，此处仅作为 serveErrCh 回收的兜底上界（正常路径立即就绪）；
	//   - 若优雅预算耗尽仍有服务未完成，则进入强制回收；本函数内管理 HTTP 与内部 gRPC 的两阶段停机
	//     受 cfg.ShutdownTimeout + forceReclaimTimeout 约束，不包含进程其他资源的独立关闭预算。
	forceCtx, cancelForce := context.WithTimeout(context.Background(), forceReclaimTimeout)
	defer cancelForce()

	if !httpShutdownDone || httpShutdownErr != nil {
		if !httpShutdownDone {
			httpShutdownErr = fmt.Errorf("worker admin http graceful shutdown timed out: %w", shutdownCtx.Err())
		}
		cancelHTTPReqs()
		if closeErr := httpSrv.Close(); closeErr != nil {
			httpShutdownErr = errors.Join(httpShutdownErr, fmt.Errorf("force close worker admin http: %w", closeErr))
		}
		if !httpShutdownDone {
			select {
			case err := <-httpShutdownErrCh:
				httpShutdownDone = true
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					httpShutdownErr = errors.Join(httpShutdownErr, fmt.Errorf("shutdown worker admin http: %w", err))
				}
			case <-forceCtx.Done():
				httpShutdownErr = errors.Join(httpShutdownErr, fmt.Errorf("wait worker admin http shutdown: %w", forceCtx.Err()))
			}
		}
	}

	if !grpcDone {
		logger.Warn("worker grpc graceful stop timed out, entering bounded forced reclaim",
			"grpc_addr", grpcAddr,
			"shutdown_timeout", cfg.ShutdownTimeout.String(),
			"force_reclaim_timeout", forceReclaimTimeout.String(),
		)
		grpcShutdownErr = fmt.Errorf("grpc graceful stop timed out: %w", shutdownCtx.Err())

		// 取消在途执行器上下文并异步调用 grpcSrv.Stop 关闭所有 gRPC 传输层。
		cancelForceStop()
		grpcStopDone := make(chan struct{})
		// 该 goroutine 仅用于使 grpcSrv.Stop 的内部等待受 forceCtx 约束，不产生无限后台任务。
		go func() {
			defer close(grpcStopDone)
			grpcSrv.Stop()
		}()

		if err := waitDone(forceCtx, grpcStopDone); err != nil {
			grpcShutdownErr = errors.Join(grpcShutdownErr, fmt.Errorf("grpc forced stop timed out: %w", err))
		}
		if err := adm.WaitDrained(forceCtx); err != nil {
			snap := adm.Snapshot()
			logger.Error("worker forced shutdown reclaim budget exceeded with active tasks still running",
				"active_requests", snap.ActiveRequests,
				"force_reclaim_timeout", forceReclaimTimeout.String(),
			)
			grpcShutdownErr = errors.Join(grpcShutdownErr, fmt.Errorf("forced shutdown reclaim timed out with %d active request(s): %w", snap.ActiveRequests, err))
		}
		// 正常可取消执行器退出后 GracefulStop 会立即释放 handlersWG 并关闭 grpcGracefulDone；
		// 若执行器不合作导致 forceCtx 已耗尽，此处有界返回而非永久挂死。
		if err := waitDone(forceCtx, grpcGracefulDone); err != nil {
			grpcShutdownErr = errors.Join(grpcShutdownErr, fmt.Errorf("wait grpc graceful stop after forced stop: %w", err))
		}
	}

	var httpServeErr, grpcServeErr error
	if !httpServeConsumed {
		select {
		case httpServeErr = <-httpErrCh:
		case <-forceCtx.Done():
			httpServeErr = fmt.Errorf("wait worker admin http serve exit: %w", forceCtx.Err())
		}
	}
	if !grpcServeConsumed {
		select {
		case grpcServeErr = <-grpcErrCh:
		case <-forceCtx.Done():
			grpcServeErr = fmt.Errorf("wait worker grpc serve exit: %w", forceCtx.Err())
		}
	}

	if err := errors.Join(triggerErr, httpShutdownErr, grpcShutdownErr, httpServeErr, grpcServeErr); err != nil {
		return err
	}

	logger.Info("worker stopped cleanly", "admin_addr", adminAddr, "grpc_addr", grpcAddr)
	return nil
}

func waitDone(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func buildWorkerMetrics(cfg config.WorkerConfig, adm *worker.Admission) (*observability.WorkerMetrics, error) {
	isMock := cfg.Backend == config.WorkerBackendMock
	return observability.NewWorkerMetrics(isMock, func() observability.WorkerSnapshot {
		snap := adm.Snapshot()
		out := observability.WorkerSnapshot{
			ActiveRequests:  int(snap.ActiveRequests),
			GPUGuardEnabled: snap.GPU.Enabled,
			GPUGuardState:   gpuStateLabel(snap.GPU),
		}
		if snap.GPU.Enabled && snap.GPU.HasSample && snap.GPU.TotalBytes > 0 {
			out.HasGPUSample = true
			out.GPUMemoryRatio = float64(snap.GPU.UsedBytes) / float64(snap.GPU.TotalBytes)
			if !snap.GPU.SampledAt.IsZero() {
				out.GPUSampleAge = time.Since(snap.GPU.SampledAt)
			}
		}
		return out
	})
}

func gpuStateLabel(s gpuguard.Snapshot) string {
	if !s.Enabled {
		return "disabled"
	}
	switch s.State {
	case gpuguard.StateOK:
		return "ok"
	case gpuguard.StatePaused:
		return "paused"
	case gpuguard.StateStale:
		return "stale"
	default:
		return "disabled"
	}
}
