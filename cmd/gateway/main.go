// Command gateway 启动 InferGate 的 Gateway 独立进程。
//
// 职责边界：
//   - 从环境变量加载并校验 Gateway 启动配置（监听地址、入口 Handler 上限、静态 Bearer 密钥、
//     静态初始 Worker 实例列表、模型别名映射、max_tokens 边界、请求总超时、SSE 安全上限与远程池配置）。
//   - 使用 gin.New() 挂载 GET /healthz（存活检查）与 POST /v1/chat/completions（非流式 Unary 与流式 SSE），
//     复用 internal/httpserver.Serve 管理 HTTP 监听与优雅停机；当前未实现契约中的 /readyz。
//   - 由 internal/workerregistry 为每个已注册 Worker 实例创建并复用唯一 grpc.ClientConn（同一连接承载
//     Generate、GenerateStream、Health.Check 与 GetStatus），运行连续两次健康确认与 5 秒过期停派；
//     静态配置与 Kubernetes EndpointSlice 动态发现共用同一 Registry 协调入口。
//   - runWithDeps 统一持有 Registry 生命周期：启动中途失败立即释放本批已建连接，正常停机按
//     “停派 -> 停探测 -> 排空在途请求 -> 等待最后 Lease 并关闭 ClientConn”顺序收口。
package main

import (
	"context"
	"errors"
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
	"github.com/Li-PengSheng/InferGate/internal/k8sdiscovery"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
	"github.com/Li-PengSheng/InferGate/internal/workerregistry"
)

const (
	serviceName = "gateway"
	// workerRegistryCloseTimeout 是 HTTP 排空/强停返回后，Registry 等待旧探测/最后 Lease 的预算。
	// 与 httpserver.Serve 使用的 shutdownTimeout 分开（默认 5s + 2s）；该预算不约束 Prober.Stop
	// 或底层 Client.Close 的自身耗时。
	workerRegistryCloseTimeout = 2 * time.Second
)

// closableWorkerClient 保留既有装配测试使用的接口别名；连接与健康探测生命周期由 workerregistry 唯一持有。
type closableWorkerClient = workerregistry.Client

// closableRemoteClient 统一管理远程 OpenAI 兼容 HTTP 客户端的创建与排空后空闲连接清理。
type closableRemoteClient interface {
	gateway.RemotePoolClient
	io.Closer
}

// remoteClientAdapter 在装配层桥接 backend.OpenAICompatClient 与 gateway.RemotePoolClient，
// 保持 internal/backend 不反向依赖 internal/gateway。
type remoteClientAdapter struct {
	*backend.OpenAICompatClient
}

func (a remoteClientAdapter) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, includeUsage bool) (gateway.GenerateChunkStream, error) {
	return a.OpenAICompatClient.GenerateStream(ctx, req, includeUsage)
}

type workerClientFactory = workerregistry.ClientFactory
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
		workerregistry.NewWorkerClient,
		net.Listen,
		logger,
		shutdownTimeout,
	)
}

func effectiveWorkers(cfg config.GatewayConfig) []config.WorkerInstanceConfig {
	if cfg.DiscoveryMode == config.DiscoveryModeKubernetes {
		// kubernetes 模式下静态列表必须为空，实例全部由 EndpointSlice 发现后经 Registry.Reconcile 投递。
		return nil
	}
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

// workerDiscovery 抽象 Gateway 动态 Worker 来源的启动/停止生命周期；生产实现为 k8sdiscovery.Discoverer。
type workerDiscovery interface {
	Start(context.Context) error
	Stop()
}

// defaultWorkerDiscovery 按配置构造 Kubernetes EndpointSlice 发现器，并复用 Registry 作为唯一协调目标。
func defaultWorkerDiscovery(cfg config.GatewayConfig, registry *workerregistry.Registry, logger *slog.Logger) (workerDiscovery, error) {
	if cfg.Kubernetes == nil {
		return nil, errors.New("kubernetes discovery config is missing")
	}
	return k8sdiscovery.New(k8sdiscovery.Config{
		Namespace:  cfg.Kubernetes.Namespace,
		Service:    cfg.Kubernetes.Service,
		PortName:   cfg.Kubernetes.PortName,
		Capacity:   cfg.WorkerCapacity,
		Reconciler: registry,
		Logger:     logger,
	})
}

// newWorkerDiscovery 是装配层测试缝：生产固定为 defaultWorkerDiscovery，测试可注入桩以验证生命周期与失败清理。
var newWorkerDiscovery = defaultWorkerDiscovery

// initTracing 是装配层测试缝：生产固定为 observability.InitTracing，测试可注入失败或可控关闭观测。
var initTracing = observability.InitTracing

// runWithDeps 是 Tracing、共享 Worker 连接、健康探测与调度器的唯一生命周期所有者。
//
// 三条路径的资源所有权与关闭顺序：
//   - 启动失败：先初始化 Tracing（早于连接与 Listener，失败时无资源遗留）；后续 Registry.Reconcile、
//     Listener 绑定或发现启动失败时，按 defer 逆序回收已创建的远程客户端、发现器、Registry 连接、调度器与 Tracing，
//     未移交的监听器由对应失败分支立即关闭，均不触碰未创建资源。
//   - 正常退出：停机信号先关闭调度器新准入并令 Registry.Stop 停止协调/探测；httpserver.Serve 在 shutdownTimeout
//     内排空请求；返回后先释放远程客户端，再在 workerRegistryCloseTimeout 内调用 Registry.Close 等待最后 Lease
//     并关闭全部 Worker ClientConn，随后关闭调度器，最后在有界超时内关闭 Tracing。
//   - 强停：httpserver.Serve 排空超时后取消请求上下文并强关连接；Registry.Close 仍使用独立有限预算，
//     等到最后 Lease 才正常关闭；预算耗尽则强制断开并返回 ErrCloseTimeout。
//
// Registry.Close 的错误会合并进 runWithDeps 的返回值，不因仅记录日志而被吞掉。
func runWithDeps(
	ctx context.Context,
	cfg config.GatewayConfig,
	newClient workerClientFactory,
	listen listenerFactory,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
	proberOpts ...workerclient.ProberOption,
) (returnErr error) {
	if cfg.DiscoveryMode == "" {
		// 手工装配测试与旧调用方未显式设置时按默认静态模式处理；LoadGateway 已显式写入 static。
		cfg.DiscoveryMode = config.DiscoveryModeStatic
	}
	// 阶段 1：在创建任何 Worker ClientConn 之前初始化 Tracing。
	// otelgrpc 的 StatsHandler 在构造时读取当前全局 TracerProvider 与传播器；先初始化可确保
	// ClientConn 的 StatsHandler 直接使用本轮启动配置的全局 Provider（启用时为新建 SDK Provider，关闭时保持默认行为），
	// 不依赖全局 Provider 的延迟委托时机。同时早于端口绑定，初始化失败时不会遗留 Listener。
	// defer 最后执行，保证 HTTP 排空且连接关闭后再有界关闭 TracerProvider。
	shutdownTracing, err := initTracing(ctx, observability.TracingConfig{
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

	// 阶段 2：创建 Gateway 模型池单层有界 FIFO 调度器。本地池接受动态实例且初始零实例；
	// 静态配置也通过 Registry 的幂等期望集合注册，静态与动态共用同一条连接/探测路径。
	schedCfg := scheduler.Config{
		Pools: []scheduler.PoolConfig{
			{
				Name:             cfg.ModelAlias,
				Capacity:         cfg.LocalMaxConcurrency,
				QueueCapacity:    cfg.LocalQueueCapacity,
				MaxQueueWait:     cfg.LocalMaxQueueWait,
				DynamicInstances: true,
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

	// 创建实例协调器 Registry，它是全部 Worker ClientConn、健康探测与解析映射的唯一所有者。
	registry, err := workerregistry.New(workerregistry.Config{
		Scheduler:     sched,
		NewClient:     newClient,
		ProberOptions: proberOpts,
	})
	if err != nil {
		return fmt.Errorf("init worker registry: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), workerRegistryCloseTimeout)
		defer cancel()
		if closeErr := registry.Close(closeCtx); closeErr != nil {
			logger.Warn("close worker registry failed", "err", closeErr)
			returnErr = errors.Join(returnErr, closeErr)
		}
	}()

	// 登记启动时的静态 Worker 期望集合；Kubernetes 动态发现复用同一 Reconcile 入口。
	desired := make([]workerregistry.Instance, 0, len(workers))
	for _, w := range workers {
		desired = append(desired, workerregistry.Instance{ID: w.ID, Addr: w.Addr, Capacity: w.Capacity})
	}
	if err := registry.Reconcile(desired); err != nil {
		return fmt.Errorf("init worker registry desired instances: %w", err)
	}

	// Kubernetes 发现此处仅创建对象；首次 informer 同步与协调在 Registry.Start 之后执行。
	// defer 顺序保证停机时先停发现器（等待协调循环退出），再由 Registry.Close 回收连接。
	var discovery workerDiscovery
	if cfg.DiscoveryMode == config.DiscoveryModeKubernetes {
		d, diskErr := newWorkerDiscovery(cfg, registry, logger)
		if diskErr != nil {
			return fmt.Errorf("init kubernetes worker discovery: %w", diskErr)
		}
		discovery = d
		defer discovery.Stop()
	}

	// 若配置了可选远程兼容池，创建复用的远程 HTTP 客户端并登记排空后唯一清理入口。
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

	// 创建 Gateway 独立 Prometheus Registry（queue_depth / inflight 直读 sched 快照）。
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

	// 先启动探测循环，再登记停机回调；即使 ctx 已取消，AfterFunc 也会立即执行。
	if err := registry.Start(ctx); err != nil {
		_ = ln.Close()
		if adminLn != nil {
			_ = adminLn.Close()
		}
		if pprofLn != nil {
			_ = pprofLn.Close()
		}
		return fmt.Errorf("start worker registry: %w", err)
	}
	if discovery != nil {
		if startErr := discovery.Start(ctx); startErr != nil {
			_ = ln.Close()
			if adminLn != nil {
				_ = adminLn.Close()
			}
			if pprofLn != nil {
				_ = pprofLn.Close()
			}
			return fmt.Errorf("start kubernetes worker discovery: %w", startErr)
		}
	}
	// 收到停机信号时立即停止调度器新准入（唤醒未派发等待者返回 503），并停止协调与健康探测；
	// 已派发在途请求仍持有 Lease，待 httpserver.Serve 排空/强停返回后由 registry.Close 在有限预算内回收连接。
	stopOnShutdown := context.AfterFunc(ctx, func() {
		_ = sched.Close()
		registry.Stop()
	})
	defer stopOnShutdown()

	// 阶段 4：运行公开 HTTP 与内部管理 HTTP 服务并等待排空退出；返回后由 defer 按序收尾协调器、调度器与远程连接。
	return serveGateway(
		ctx,
		cfg,
		registry,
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

// serveGateway 借用只读的 Registry、远程客户端与调度器装配 Gin Router 并运行 HTTP 生命周期。
// 本函数不持有也不关闭 Registry、远程客户端或调度器，确保资源释放严格发生在 httpserver.Serve 退出之后且仅由所有者执行一次。
func serveGateway(
	ctx context.Context,
	cfg config.GatewayConfig,
	workerRegistry *workerregistry.Registry,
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
		WorkerResolver:     workerRegistry,
		HealthReporter:     workerRegistry,
		Scheduler:          sched,
		Metrics:            gwMetrics,
		Logger:             logger,
	}

	workers := effectiveWorkers(cfg)
	logFields := []any{
		"service", serviceName,
		"addr", ln.Addr().String(),
		"worker_count", len(workers),
		"discovery_mode", cfg.DiscoveryMode,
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
