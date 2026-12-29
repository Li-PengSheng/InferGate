// Command gateway 启动 InferGate 的 Gateway 独立进程。
//
// 当前阶段职责边界：
//   - 从环境变量加载并校验 Gateway 启动配置（监听地址、入口 Handler 上限、静态 Bearer 密钥、
//     单个静态 Worker 地址、静态模型别名映射、max_tokens 边界、请求总超时与 SSE 安全上限）。
//   - 使用 gin.New() 挂载 GET /healthz（存活检查）与 POST /v1/chat/completions（非流式 Unary 与流式 SSE），
//     复用 internal/httpserver.Serve 管理 HTTP 监听与优雅停机，不伪造 /readyz 就绪状态。
//   - 在 Gateway 进程生命周期内复用单个 workerclient.Client（共享 grpc.ClientConn），
//     由 runWithDeps 唯一持有其创建与关闭所有权：启动失败时立即释放，正常停机时先排空 HTTP 再关闭一次；
//     serveGateway 仅借用只读推理接口，不负责关闭连接。
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/config"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/httpserver"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
)

const serviceName = "gateway"

// readonlyWorkerClient 仅供 serveGateway 借用，包含 Unary 与 Streaming 调用能力但不暴露 Close。
type readonlyWorkerClient interface {
	gateway.UnaryWorkerClient
	gateway.StreamWorkerClient
}

// closableWorkerClient 仅在连接所有者（runWithDeps）内部使用，统一管理共享 ClientConn 的创建与唯一关闭。
type closableWorkerClient interface {
	readonlyWorkerClient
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

// runWithDeps 是共享 Worker ClientConn 的唯一生命周期所有者。
//
// 所有权与关闭顺序保证：
//   - 在此创建 workerClient，并注册唯一关闭入口（defer）；
//   - 启动期若 net.Listen 或路由初始化失败，defer 在返回前立即关闭 workerClient，无连接泄漏；
//   - 正常运行时 serveGateway 仅借用 gateway.UnaryWorkerClient，直到 httpserver.Serve
//     停止监听并完成在途 HTTP 请求排空（或超时强停）返回后，defer 才关闭共享 ClientConn；
//   - workerclient.Client 内部仍保留 sync.Once 作为防御性幂等保障。
func runWithDeps(
	ctx context.Context,
	cfg config.GatewayConfig,
	newClient workerClientFactory,
	listen listenerFactory,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
) error {
	// 阶段 2：创建可复用的 Worker gRPC Client（延迟建连，不要求 Worker 已在线）。
	workerClient, err := newClient(cfg.WorkerAddr)
	if err != nil {
		return fmt.Errorf("init worker client: %w", err)
	}
	defer func() {
		if closeErr := workerClient.Close(); closeErr != nil {
			logger.Warn("close worker client conn failed", "err", closeErr)
		}
	}()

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
	// 本地静态 Worker 实例 ID 仅在 Gateway 侧独立维护 local_reserved，不读取 Worker 进程内部配置。
	// 入队观测通过有界非阻塞通道移交单个独立日志协程消费，确保慢日志或堵塞 stderr 绝不阻塞调度循环。
	enqueueEvents := make(chan scheduler.EnqueueEvent, 64)
	eventStop := make(chan struct{})
	var eventWG sync.WaitGroup
	eventWG.Add(1)
	// 退出条件：sched.Close() 返回后由本函数 defer 关闭 eventStop，由 eventWG 等待该协程退出。
	// 注：Go 运行时无法抢占卡在 OS stderr 写入系统调用中的日志输出，但调度核心与 HTTP 排空均不受其阻塞。
	go func() {
		defer eventWG.Done()
		for {
			select {
			case <-eventStop:
				return
			case ev := <-enqueueEvents:
				logger.Info("gateway request queued",
					"pool", ev.Pool,
					"queue_depth", ev.QueueDepth,
				)
			}
		}
	}()
	defer func() {
		close(eventStop)
		eventWG.Wait()
	}()

	localInstanceID := "static-worker:" + cfg.WorkerAddr
	schedCfg := scheduler.Config{
		EnqueueEvents: enqueueEvents,
		Instances: []scheduler.InstanceConfig{
			{
				ID:       localInstanceID,
				Capacity: cfg.WorkerCapacity,
			},
		},
		Pools: []scheduler.PoolConfig{
			{
				Name:          cfg.ModelAlias,
				Capacity:      cfg.LocalMaxConcurrency,
				QueueCapacity: cfg.LocalQueueCapacity,
				MaxQueueWait:  cfg.LocalMaxQueueWait,
				Direct:        false,
				InstanceIDs:   []string{localInstanceID},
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

	// 收到停机信号时立即关闭调度器新准入并唤醒未派发的队列等待者（返回 503），
	// 已派发在途请求仍持有 Lease 并在 httpserver.Serve 的优雅排空窗口内完成并安全归还。
	stopSchedAfter := context.AfterFunc(ctx, func() {
		_ = sched.Close()
	})
	defer stopSchedAfter()

	// 阶段 3：同步绑定 TCP 监听端口。
	// 先显式 listen 再移交 httpserver.Serve，可在端口被占用时立即同步失败并触发上方 defer 关闭连接资源。
	ln, err := listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen gateway http on %s: %w", cfg.HTTPAddr, err)
	}

	// 阶段 4：运行 HTTP 服务并等待排空退出；返回后由本函数唯一 defer 关闭调度器、远程空闲连接与共享 ClientConn。
	return serveGateway(ctx, cfg, workerClient, remoteClient, sched, ln, logger, shutdownTimeout)
}

// serveGateway 借用只读的本地/远程后端客户端与调度器装配 Gin Router 并运行 HTTP 生命周期。
// 本函数不持有也不关闭后端客户端或调度器，确保资源释放严格发生在 httpserver.Serve 退出之后且仅由所有者执行一次。
func serveGateway(
	ctx context.Context,
	cfg config.GatewayConfig,
	workerClient readonlyWorkerClient,
	remoteClient gateway.RemotePoolClient,
	sched *scheduler.Scheduler,
	ln net.Listener,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
) error {
	limiter, err := gateway.NewHandlerLimiter(cfg.MaxHandlers)
	if err != nil {
		_ = ln.Close()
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
		WorkerClient:       workerClient,
		StreamClient:       workerClient,
		Scheduler:          sched,
		Logger:             logger,
	}

	logFields := []any{
		"service", serviceName,
		"addr", ln.Addr().String(),
		"worker_addr", cfg.WorkerAddr,
		"model_alias", cfg.ModelAlias,
		"upstream_model", cfg.UpstreamModel,
		"max_handlers", cfg.MaxHandlers,
		"local_max_concurrency", cfg.LocalMaxConcurrency,
		"worker_capacity", cfg.WorkerCapacity,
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
		return fmt.Errorf("init gateway router: %w", err)
	}

	// 启动日志仅记录脱敏后的运行参数，严禁打印 cfg.APIKey、cfg.Remote.APIKey 或整个 cfg 结构体。
	logger.Info("gateway listening", logFields...)

	return httpserver.Serve(ctx, ln, router, logger, shutdownTimeout)
}
