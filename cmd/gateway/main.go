// Command gateway 启动 InferGate 的 Gateway 独立进程。
//
// 当前阶段职责边界：
//   - 从环境变量加载并校验 Gateway 启动配置（监听地址、入口 Handler 上限、静态 Bearer 密钥、
//     静态单/多 Worker 实例列表、静态模型别名映射、max_tokens 边界、请求总超时与 SSE 安全上限）。
//   - 使用 gin.New() 挂载 GET /healthz（存活检查）与 POST /v1/chat/completions（非流式 Unary 与流式 SSE），
//     复用 internal/httpserver.Serve 管理 HTTP 监听与优雅停机，不伪造 /readyz 就绪状态。
//   - 为每个静态 Worker 实例创建并复用唯一 grpc.ClientConn（同一连接承载 Generate、GenerateStream、
//     Health.Check 与 GetStatus），启动每实例独立的健康探测循环（连续两次正常后开放接流，5 秒过期停派），
//     由 runWithDeps 唯一持有全部连接与探测器的生命周期：启动中途失败立即释放已建连接，
//     正常停机按“停派 -> 取消探测 -> 排空在途请求 -> 关闭全部 ClientConn”顺序收口。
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

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
)

const serviceName = "gateway"

// readonlyWorkerClient 仅供 serveGateway 借用，包含 Unary 与 Streaming 调用能力但不暴露 Close。
type readonlyWorkerClient interface {
	gateway.UnaryWorkerClient
	gateway.StreamWorkerClient
}

// closableWorkerClient 仅在连接所有者（runWithDeps）内部使用，统一管理共享 ClientConn 的推理、健康探测与唯一关闭。
type closableWorkerClient interface {
	readonlyWorkerClient
	workerclient.ProbeTarget
	io.Closer
}

// closableRemoteClient 统一管理远程 OpenAI 兼容 HTTP 客户端的创建与排空后空闲连接清理。
type closableRemoteClient interface {
	gateway.RemotePoolClient
	io.Closer
}

// workerClientAdapter 在装配层桥接 workerclient.Client 与 gateway.StreamWorkerClient，
// 保持 internal/workerclient 与 internal/gateway 互不依赖。
type workerClientAdapter struct {
	*workerclient.Client
}

func (a workerClientAdapter) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (gateway.GenerateChunkStream, error) {
	return a.Client.GenerateStream(ctx, req)
}

// remoteClientAdapter 在装配层桥接 backend.OpenAICompatClient 与 gateway.RemotePoolClient，
// 保持 internal/backend 不反向依赖 internal/gateway。
type remoteClientAdapter struct {
	*backend.OpenAICompatClient
}

func (a remoteClientAdapter) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (gateway.GenerateChunkStream, error) {
	return a.OpenAICompatClient.GenerateStream(ctx, req, includeUsage)
}

// staticWorkerResolver 按调度器颁发的 Lease.InstanceID 精确解析对应静态 Worker 的复用客户端，
// 绝不静默回退到默认或首个 Worker。
type staticWorkerResolver struct {
	clients map[string]readonlyWorkerClient
}

func (r staticWorkerResolver) Resolve(instanceID string) (gateway.UnaryWorkerClient, gateway.StreamWorkerClient, bool) {
	c, ok := r.clients[instanceID]
	if !ok || c == nil {
		return nil, nil, false
	}
	return c, c, true
}

// proberHealthReporter 在装配层桥接 workerclient.Prober 与 gateway.InstanceHealthReporter。
type proberHealthReporter struct {
	prober *workerclient.Prober
}

func (r proberHealthReporter) ReportFailure(instanceID string, reason scheduler.UnavailableReason) {
	if r.prober == nil {
		return
	}
	r.prober.ReportFailure(instanceID, workerclient.HealthReason(reason))
}

type workerClientFactory func(target string) (closableWorkerClient, error)
type listenerFactory func(network, address string) (net.Listener, error)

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

// run 从环境变量加载配置，并交由 runWithDeps 统一装配与管理资源生命周期。
func run(ctx context.Context, logger *slog.Logger, shutdownTimeout time.Duration) error {
	// 阶段 1：加载并校验配置。校验失败时不打印完整配置或密钥原文，只透出出错字段名和原因。
	cfg, err := config.LoadGateway()
	if err != nil {
		return fmt.Errorf("load gateway config: %w", err)
	}

	return runWithDeps(
		ctx,
		cfg,
		func(target string) (closableWorkerClient, error) {
			c, err := workerclient.New(target)
			if err != nil {
				return nil, err
			}
			return workerClientAdapter{Client: c}, nil
		},
		net.Listen,
		logger,
		shutdownTimeout,
	)
}

func effectiveWorkers(cfg config.GatewayConfig) []config.WorkerInstanceConfig {
	if len(cfg.Workers) > 0 {
		return cfg.Workers
	}
	return []config.WorkerInstanceConfig{
		{
			ID:       "static-worker:" + cfg.WorkerAddr,
			Addr:     cfg.WorkerAddr,
			Capacity: cfg.WorkerCapacity,
		},
	}
}

// runWithDeps 是全部共享 Worker ClientConn、健康探测器与调度器的唯一生命周期所有者。
//
// 所有权与关闭顺序保证（defer LIFO）：
//  1. 按静态列表创建每实例唯一的 ClientConn；任一失败立即关闭此前已建连接；
//  2. 创建调度器（静态实例初始为 Unavailable，待连续两次健康探测成功后开放）与每实例独立 Prober；
//  3. 收到停机信号时立即关闭调度器新准入（唤醒未派发队列）并取消健康探测；
//  4. httpserver.Serve 停止监听并排空在途 HTTP/RPC 请求；
//  5. httpserver.Serve 返回后依次执行：prober.Stop()（等待探测协程全退出）-> sched.Close()
//     -> remoteClient.Close() -> 关闭全部 Worker ClientConn，绝不提前撕毁在途 RPC 连接。
func runWithDeps(
	ctx context.Context,
	cfg config.GatewayConfig,
	newClient workerClientFactory,
	listen listenerFactory,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
	proberOpts ...workerclient.ProberOption,
) error {
	// 阶段 1b：初始化可选 OpenTelemetry Trace（默认关闭，不依赖 Jaeger；停机时在 HTTP 排空后以独立有界超时关闭）。
	shutdownTracing, err := observability.InitTracing(ctx, observability.TracingConfig{
		Enabled:      cfg.OTel.Enabled,
		OTLPEndpoint: cfg.OTel.OTLPEndpoint,
		ServiceName:  cfg.OTel.ServiceName,
		SampleRatio:  cfg.OTel.SampleRatio,
	})
	if err != nil {
		return fmt.Errorf("init gateway tracing: %w", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), observability.DefaultTracingShutdownTimeout)
		defer cancel()
		if shutErr := shutdownTracing(shutCtx); shutErr != nil {
			logger.Warn("shutdown gateway tracing failed", "err", shutErr)
		}
	}()

	workers := effectiveWorkers(cfg)

	// 阶段 2：为每个静态 Worker 实例创建长期复用的 gRPC Client（延迟建连，不要求 Worker 已在线）。
	clients := make(map[string]closableWorkerClient, len(workers))
	readonlyClients := make(map[string]readonlyWorkerClient, len(workers))
	probeTargets := make(map[string]workerclient.ProbeTarget, len(workers))
	closeAllClients := func() {
		for id, c := range clients {
			if closeErr := c.Close(); closeErr != nil {
				logger.Warn("close worker client conn failed", "instance_id", id, "err", closeErr)
			}
		}
	}

	for _, w := range workers {
		c, err := newClient(w.Addr)
		if err != nil {
			closeAllClients()
			return fmt.Errorf("init worker client %s: %w", w.ID, err)
		}
		clients[w.ID] = c
		readonlyClients[w.ID] = c
		probeTargets[w.ID] = c
	}
	defer closeAllClients()

	// 阶段 2b：若配置了可选远程兼容池，创建复用的远程 HTTP 客户端并登记排空后唯一清理入口。
	var remoteClient closableRemoteClient
	if cfg.Remote != nil {
		rc, err := backend.NewOpenAICompatClient(cfg.Remote.BaseURL, cfg.Remote.APIKey)
		if err != nil {
			return fmt.Errorf("init remote pool client: %w", err)
		}
		remoteClient = remoteClientAdapter{OpenAICompatClient: rc}
		defer func() {
			if closeErr := remoteClient.Close(); closeErr != nil {
				logger.Warn("close remote pool client failed", "err", closeErr)
			}
		}()
	}

	// 阶段 2c：创建 Gateway 模型池单层有界 FIFO 调度器并登记停机清理。
	// 所有静态本地 Worker 初始标记为 Unavailable=true，必须通过连续两次健康探测（Health SERVING + 有效 GetStatus）后才允许接流。
	schedInstances := make([]scheduler.InstanceConfig, 0, len(workers))
	localInstanceIDs := make([]string, 0, len(workers))
	for _, w := range workers {
		schedInstances = append(schedInstances, scheduler.InstanceConfig{
			ID:                w.ID,
			Capacity:          w.Capacity,
			Unavailable:       true,
			UnavailableReason: scheduler.UnavailableReasonUnavailable,
		})
		localInstanceIDs = append(localInstanceIDs, w.ID)
	}
	schedCfg := scheduler.Config{
		Instances: schedInstances,
		Pools: []scheduler.PoolConfig{
			{
				Name:          cfg.ModelAlias,
				Capacity:      cfg.LocalMaxConcurrency,
				QueueCapacity: cfg.LocalQueueCapacity,
				MaxQueueWait:  cfg.LocalMaxQueueWait,
				Direct:        false,
				InstanceIDs:   localInstanceIDs,
			},
		},
	}
	if cfg.Remote != nil {
		schedCfg.Pools = append(schedCfg.Pools, scheduler.PoolConfig{
			Name:          cfg.Remote.ModelAlias,
			Capacity:      cfg.Remote.MaxConcurrency,
			QueueCapacity: cfg.Remote.QueueCapacity,
			MaxQueueWait:  cfg.Remote.MaxQueueWait,
			Direct:        true,
		})
	}
	sched, err := scheduler.New(schedCfg)
	if err != nil {
		return fmt.Errorf("init gateway scheduler: %w", err)
	}
	defer func() {
		if closeErr := sched.Close(); closeErr != nil {
			logger.Warn("close gateway scheduler failed", "err", closeErr)
		}
	}()

	// 阶段 2d：创建每实例独立的健康探测器（携带单调版本号与样本有效截止时间单向同步至调度器，并在推理故障时支持同步隔离）。
	prober := workerclient.NewProber(
		probeTargets,
		func(instanceID string, update workerclient.HealthUpdate) {
			sched.UpdateInstanceHealth(instanceID, scheduler.InstanceHealthUpdate{
				Version:          update.Version,
				Available:        update.Available,
				Reason:           scheduler.UnavailableReason(update.Reason),
				StatusValidUntil: update.StatusValidUntil,
				GPUValidUntil:    update.GPUValidUntil,
			})
		},
		proberOpts...,
	)
	defer prober.Stop()

	// 阶段 2e：创建 Gateway 独立 Prometheus Registry（queue_depth / inflight 直读 sched 快照）。
	gwMetrics, err := observability.NewGatewayMetrics(sched)
	if err != nil {
		return fmt.Errorf("init gateway metrics: %w", err)
	}

	// 阶段 3：同步绑定公开 HTTP 与内部管理 HTTP（仅暴露 /metrics 与 /healthz）端口。
	// 若任一端口绑定失败，必须立即关闭另一已绑定 Listener 并触发上方 defer 清理全部连接资源。
	ln, err := listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen gateway http on %s: %w", cfg.HTTPAddr, err)
	}

	var adminLn net.Listener
	if cfg.AdminAddr != "" {
		adminLn, err = listen("tcp", cfg.AdminAddr)
		if err != nil {
			_ = ln.Close()
			return fmt.Errorf("listen gateway admin http on %s: %w", cfg.AdminAddr, err)
		}
	}

	var pprofLn net.Listener
	if cfg.PProf.Enabled {
		pprofLn, err = listen("tcp", cfg.PProf.Addr)
		if err != nil {
			_ = ln.Close()
			if adminLn != nil {
				_ = adminLn.Close()
			}
			return fmt.Errorf("listen gateway pprof http on %s: %w", cfg.PProf.Addr, err)
		}
	}

	// 收到停机信号时立即停止调度器新准入（唤醒未派发等待者返回 503）并停止健康探测，
	// 已派发在途请求仍持有 Lease 并在 httpserver.Serve 排空窗口内完成退出。
	stopOnShutdown := context.AfterFunc(ctx, func() {
		_ = sched.Close()
		prober.Stop()
	})
	defer stopOnShutdown()

	prober.Start(ctx)

	// 阶段 4：运行公开 HTTP 与内部管理 HTTP 服务并等待排空退出；返回后由 defer 按序收尾探测、调度器、远程连接与全部 Worker ClientConn。
	return serveGateway(
		ctx,
		cfg,
		staticWorkerResolver{clients: readonlyClients},
		proberHealthReporter{prober: prober},
		remoteClient,
		sched,
		gwMetrics,
		ln,
		adminLn,
		pprofLn,
		logger,
		shutdownTimeout,
	)
}

// serveGateway 借用只读的本地/远程后端客户端与调度器装配 Gin Router 并运行 HTTP 生命周期。
// 本函数不持有也不关闭后端客户端、探测器或调度器，确保资源释放严格发生在 httpserver.Serve 退出之后且仅由所有者执行一次。
func serveGateway(
	ctx context.Context,
	cfg config.GatewayConfig,
	workerResolver gateway.WorkerClientResolver,
	healthReporter gateway.InstanceHealthReporter,
	remoteClient gateway.RemotePoolClient,
	sched *scheduler.Scheduler,
	gwMetrics *observability.GatewayMetrics,
	ln net.Listener,
	adminLn net.Listener,
	pprofLn net.Listener,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
) error {
	limiter, err := gateway.NewHandlerLimiter(cfg.MaxHandlers)
	if err != nil {
		_ = ln.Close()
		if adminLn != nil {
			_ = adminLn.Close()
		}
		if pprofLn != nil {
			_ = pprofLn.Close()
		}
		return fmt.Errorf("init handler limiter: %w", err)
	}

	routerCfg := gateway.RouterConfig{
		ServiceName: serviceName,
		APIKey:      cfg.APIKey,
		Pool: gateway.StaticPoolConfig{
			ModelAlias:       cfg.ModelAlias,
			UpstreamModel:    cfg.UpstreamModel,
			DefaultMaxTokens: cfg.DefaultMaxTokens,
			MaxOutputTokens:  cfg.MaxOutputTokens,
		},
		RequestTimeout:     cfg.RequestTimeout,
		StreamWriteTimeout: cfg.StreamWriteTimeout,
		MaxSSEEventBytes:   cfg.MaxSSEEventBytes,
		Limiter:            limiter,
		WorkerResolver:     workerResolver,
		HealthReporter:     healthReporter,
		Scheduler:          sched,
		Metrics:            gwMetrics,
		Logger:             logger,
	}

	// 阶段 1b：初始化可选 OpenTelemetry Trace（默认关闭，不依赖 Jaeger；停机时在 HTTP 排空后以独立有界超时关闭）。
	shutdownTracing, err := observability.InitTracing(ctx, observability.TracingConfig{
		Enabled:      cfg.OTel.Enabled,
		OTLPEndpoint: cfg.OTel.OTLPEndpoint,
		ServiceName:  cfg.OTel.ServiceName,
		SampleRatio:  cfg.OTel.SampleRatio,
	})
	if err != nil {
		return fmt.Errorf("init gateway tracing: %w", err)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), observability.DefaultTracingShutdownTimeout)
		defer cancel()
		if shutErr := shutdownTracing(shutCtx); shutErr != nil {
			logger.Warn("shutdown gateway tracing failed", "err", shutErr)
		}
	}()

	workers := effectiveWorkers(cfg)
	logFields := []any{
		"service", serviceName,
		"addr", ln.Addr().String(),
		"worker_count", len(workers),
		"model_alias", cfg.ModelAlias,
		"upstream_model", cfg.UpstreamModel,
		"max_handlers", cfg.MaxHandlers,
		"local_max_concurrency", cfg.LocalMaxConcurrency,
		"local_queue_capacity", cfg.LocalQueueCapacity,
		"local_max_queue_wait", cfg.LocalMaxQueueWait.String(),
		"default_max_tokens", cfg.DefaultMaxTokens,
		"max_output_tokens", cfg.MaxOutputTokens,
		"request_timeout", cfg.RequestTimeout.String(),
		"stream_write_timeout", cfg.StreamWriteTimeout.String(),
		"max_sse_event_bytes", cfg.MaxSSEEventBytes,
	}

	if cfg.Remote != nil {
		routerCfg.RemotePool = &gateway.StaticPoolConfig{
			ModelAlias:       cfg.Remote.ModelAlias,
			UpstreamModel:    cfg.Remote.UpstreamModel,
			DefaultMaxTokens: cfg.Remote.DefaultMaxTokens,
			MaxOutputTokens:  cfg.Remote.MaxOutputTokens,
		}
		routerCfg.RemoteRequestTimeout = cfg.Remote.RequestTimeout
		routerCfg.RemoteClient = remoteClient
		// 仅记录脱敏后的远程池运行参数，严禁打印 cfg.Remote.APIKey。
		logFields = append(logFields,
			"remote_base_url", cfg.Remote.BaseURL,
			"remote_model_alias", cfg.Remote.ModelAlias,
			"remote_upstream_model", cfg.Remote.UpstreamModel,
			"remote_max_concurrency", cfg.Remote.MaxConcurrency,
			"remote_queue_capacity", cfg.Remote.QueueCapacity,
			"remote_max_queue_wait", cfg.Remote.MaxQueueWait.String(),
			"remote_request_timeout", cfg.Remote.RequestTimeout.String(),
		)
	}

	router, err := gateway.NewRouter(routerCfg)
	if err != nil {
		_ = ln.Close()
		if adminLn != nil {
			_ = adminLn.Close()
		}
		if pprofLn != nil {
			_ = pprofLn.Close()
		}
		return fmt.Errorf("init gateway router: %w", err)
	}

	if adminLn != nil {
		logFields = append(logFields, "admin_addr", adminLn.Addr().String())
	}
	if pprofLn != nil {
		logFields = append(logFields, "pprof_addr", pprofLn.Addr().String())
	}
	// 启动日志仅记录脱敏后的运行参数，严禁打印 cfg.APIKey、cfg.Remote.APIKey 或整个 cfg 结构体。
	logger.Info("gateway listening", logFields...)

	serveCtx, cancelServe := context.WithCancel(ctx)
	defer cancelServe()

	// 可选的独立 pprof 诊断服务：仅在配置开启时启动，收到停机信号或任一 HTTP 服务异常时
	// 立即关闭，不等待长时间 CPU profile 等诊断请求完成，避免拖延业务停机。
	var (
		pprofErrCh  chan error
		cancelPProf context.CancelFunc
	)
	if pprofLn != nil {
		pprofCtx, cancel := context.WithCancel(serveCtx)
		cancelPProf = cancel
		pprofErrCh = make(chan error, 1)
		go func() {
			err := httpserver.ServeDiagnostics(pprofCtx, pprofLn, observability.NewPProfMux(), logger)
			if err != nil {
				cancelServe()
			}
			pprofErrCh <- err
		}()
	}

	// 公开推理 HTTP 与可选内部管理 HTTP 仍复用现有 Serve：任一服务异常退出时通过 serveCtx
	// 立即触发其他服务优雅停机，返回前必定等待全部服务协程均已退出。
	var firstErr error
	if adminLn != nil {
		adminMux := httpserver.NewHealthMux(serviceName)
		adminMux.Handle("GET /metrics", gwMetrics.Handler())
		adminErrCh := make(chan error, 1)
		go func() {
			err := httpserver.Serve(serveCtx, adminLn, adminMux, logger, shutdownTimeout)
			if err != nil {
				cancelServe()
			}
			adminErrCh <- err
		}()
		if err := httpserver.Serve(serveCtx, ln, router, logger, shutdownTimeout); err != nil {
			firstErr = err
		}
		cancelServe()
		if err := <-adminErrCh; err != nil && firstErr == nil {
			firstErr = err
		}
	} else {
		if err := httpserver.Serve(serveCtx, ln, router, logger, shutdownTimeout); err != nil {
			firstErr = err
		}
		cancelServe()
	}
	if pprofErrCh != nil {
		cancelPProf()
		if err := <-pprofErrCh; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
