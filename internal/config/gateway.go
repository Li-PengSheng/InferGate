package config

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// Gateway 配置环境变量名与内置默认值。
const (
	// EnvGatewayHTTPAddr 指定 Gateway 对外 HTTP 监听地址。
	EnvGatewayHTTPAddr = "INFERGATE_GATEWAY_HTTP_ADDR"
	// EnvGatewayAdminAddr 指定 Gateway 内部管理 HTTP 监听地址（仅暴露内部 GET /metrics 与 /healthz，默认 "127.0.0.1:9092"）。
	EnvGatewayAdminAddr = "INFERGATE_GATEWAY_ADMIN_ADDR"
	// EnvGatewayMaxHandlers 指定 Gateway 入口活跃 HTTP Handler 上限（单位：个）。
	EnvGatewayMaxHandlers = "INFERGATE_GATEWAY_MAX_HANDLERS"
	// EnvGatewayAPIKey 指定 Gateway 静态 Bearer 鉴权密钥（必填，禁止内置默认密钥）。
	EnvGatewayAPIKey = "INFERGATE_GATEWAY_API_KEY"
	// EnvGatewayWorkerAddr 指定 A4 静态单个 Worker 的 gRPC 拨号目标地址（host:port）。
	// 未设置 EnvGatewayWorkers 时生效；与 EnvGatewayWorkers 显式同时配置时拒绝启动。
	EnvGatewayWorkerAddr = "INFERGATE_GATEWAY_WORKER_ADDR"
	// EnvGatewayWorkers 指定 D2 静态多 Worker 实例列表的 JSON 数组，
	// 格式如 [{"id":"worker-a","addr":"127.0.0.1:50051","capacity":2}]。
	EnvGatewayWorkers = "INFERGATE_GATEWAY_WORKERS"
	// EnvGatewayModelAlias 指定 Gateway 对外暴露的静态模型别名（如 "mock-chat"）。
	EnvGatewayModelAlias = "INFERGATE_GATEWAY_MODEL_ALIAS"
	// EnvGatewayUpstreamModel 指定转发给 Worker 的实际模型名（如 "mock"）。
	EnvGatewayUpstreamModel = "INFERGATE_GATEWAY_UPSTREAM_MODEL"
	// EnvGatewayDefaultMaxTokens 指定请求省略 max_tokens 时采用的池默认输出上限（单位：token 数）。
	EnvGatewayDefaultMaxTokens = "INFERGATE_GATEWAY_DEFAULT_MAX_TOKENS"
	// EnvGatewayMaxOutputTokens 指定请求允许的最大输出上限（单位：token 数，上限 math.MaxInt32）。
	EnvGatewayMaxOutputTokens = "INFERGATE_GATEWAY_MAX_OUTPUT_TOKENS"
	// EnvGatewayRequestTimeout 指定单个推理请求从入口开始计算的总超时预算（Go duration 格式）。
	EnvGatewayRequestTimeout = "INFERGATE_GATEWAY_REQUEST_TIMEOUT"
	// EnvGatewayStreamWriteTimeout 指定 SSE 流式响应单次下游写入与 Flush 的最长等待时间（Go duration 格式）。
	EnvGatewayStreamWriteTimeout = "INFERGATE_GATEWAY_STREAM_WRITE_TIMEOUT"
	// EnvGatewayMaxSSEEventBytes 指定单个 SSE 事件（含 "data: " 与 "\n\n"）允许的最大字节数（单位：字节）。
	EnvGatewayMaxSSEEventBytes = "INFERGATE_GATEWAY_MAX_SSE_EVENT_BYTES"
	// EnvGatewayLocalMaxConcurrency 指定本地模型池的运行并发上限（单位：请求数，范围 [1, math.MaxInt32]）。
	EnvGatewayLocalMaxConcurrency = "INFERGATE_GATEWAY_LOCAL_MAX_CONCURRENCY"
	// EnvGatewayWorkerCapacity 指定 Gateway 静态登记的本地 Worker 实例容量上限（单位：请求数，不读取 Worker 进程环境变量）。
	EnvGatewayWorkerCapacity = "INFERGATE_GATEWAY_WORKER_CAPACITY"
	// EnvGatewayDiscoveryMode 指定本地 Worker 实例来源："static"（默认）或 "kubernetes"，两者互斥。
	EnvGatewayDiscoveryMode = "INFERGATE_GATEWAY_DISCOVERY_MODE"
	// EnvGatewayK8sNamespace 指定 EndpointSlice 发现的命名空间，仅 kubernetes 模式必填。
	EnvGatewayK8sNamespace = "INFERGATE_GATEWAY_K8S_NAMESPACE"
	// EnvGatewayK8sService 指定 EndpointSlice 发现的目标 Service 名称，仅 kubernetes 模式必填。
	EnvGatewayK8sService = "INFERGATE_GATEWAY_K8S_SERVICE"
	// EnvGatewayK8sPortName 指定目标 Service 的命名 TCP 端口，仅 kubernetes 模式使用，默认 "grpc"。
	EnvGatewayK8sPortName = "INFERGATE_GATEWAY_K8S_PORT_NAME"
	// EnvGatewayLocalQueueCapacity 指定本地模型池单层有界 FIFO 等待队列上限（单位：等待请求数，范围 [0, 65536]，0 显式禁用排队）。
	EnvGatewayLocalQueueCapacity = "INFERGATE_GATEWAY_LOCAL_QUEUE_CAPACITY"
	// EnvGatewayLocalMaxQueueWait 指定本地模型池单次请求的最长排队时间（Go duration，须 > 0，实际取与总截止时间的较早者）。
	EnvGatewayLocalMaxQueueWait = "INFERGATE_GATEWAY_LOCAL_MAX_QUEUE_WAIT"

	// 以下为 B2/C1 可选远程 OpenAI 兼容模型池环境变量：未设置任何项时远程池关闭；
	// 若设置了其中任意一项，则必须完整且合法地提供必填项（基础地址、独立上游密钥与上游模型名）。
	// EnvGatewayRemoteBaseURL 指定远程 OpenAI 兼容 API 基础地址（如 "https://api.example.com/v1"）。
	EnvGatewayRemoteBaseURL = "INFERGATE_GATEWAY_REMOTE_BASE_URL"
	// EnvGatewayRemoteAPIKey 指定远程上游独立 Bearer 密钥（严禁复用或透传 Gateway 对外 API Key）。
	EnvGatewayRemoteAPIKey = "INFERGATE_GATEWAY_REMOTE_API_KEY"
	// EnvGatewayRemoteModelAlias 指定远程池对外暴露的模型别名（默认 "remote-chat"，不得与本地池重复）。
	EnvGatewayRemoteModelAlias = "INFERGATE_GATEWAY_REMOTE_MODEL_ALIAS"
	// EnvGatewayRemoteUpstreamModel 指定发往远程兼容 API 的实际模型名称。
	EnvGatewayRemoteUpstreamModel = "INFERGATE_GATEWAY_REMOTE_UPSTREAM_MODEL"
	// EnvGatewayRemoteMaxConcurrency 指定远程池独立的有界运行并发上限（单位：请求数，不占用 Worker 名额）。
	EnvGatewayRemoteMaxConcurrency = "INFERGATE_GATEWAY_REMOTE_MAX_CONCURRENCY"
	// EnvGatewayRemoteQueueCapacity 指定远程模型池单层有界 FIFO 等待队列上限（单位：等待请求数，范围 [0, 65536]，0 显式禁用排队）。
	EnvGatewayRemoteQueueCapacity = "INFERGATE_GATEWAY_REMOTE_QUEUE_CAPACITY"
	// EnvGatewayRemoteMaxQueueWait 指定远程模型池单次请求的最长排队时间（Go duration，须 > 0，SPEC 初值 2s）。
	EnvGatewayRemoteMaxQueueWait = "INFERGATE_GATEWAY_REMOTE_MAX_QUEUE_WAIT"
	// EnvGatewayRemoteDefaultMaxTokens 指定远程池省略 max_tokens 时的默认输出上限。
	EnvGatewayRemoteDefaultMaxTokens = "INFERGATE_GATEWAY_REMOTE_DEFAULT_MAX_TOKENS"
	// EnvGatewayRemoteMaxOutputTokens 指定远程池显式 max_tokens 的允许上限。
	EnvGatewayRemoteMaxOutputTokens = "INFERGATE_GATEWAY_REMOTE_MAX_OUTPUT_TOKENS"
	// EnvGatewayRemoteRequestTimeout 指定远程池请求的端到端总超时预算（Go duration 格式）。
	EnvGatewayRemoteRequestTimeout = "INFERGATE_GATEWAY_REMOTE_REQUEST_TIMEOUT"

	// MaxGatewayQueueCapacity 限制单池配置的最大等待队列容量（单位：等待请求数），防止不可信超大值引发内存膨胀或溢出。
	MaxGatewayQueueCapacity = 65536

	// DefaultGatewayHTTPAddr 是 Gateway HTTP 服务的默认监听地址。
	DefaultGatewayHTTPAddr = ":8080"
	// DefaultGatewayAdminAddr 是 Gateway 内部管理 HTTP 服务的默认监听地址（仅回环开放 /metrics）。
	DefaultGatewayAdminAddr = "127.0.0.1:9092"
	// DefaultGatewayMaxHandlers 是 Gateway 入口并发 Handler 的默认上限（单位：个）。
	DefaultGatewayMaxHandlers = 64
	// DefaultGatewayWorkerAddr 是本地单机开发场景下 Worker gRPC 的默认拨号目标地址。
	DefaultGatewayWorkerAddr = "127.0.0.1:50051"
	// DefaultGatewayModelAlias 是 A4 静态 Mock 模型池的默认对外别名。
	DefaultGatewayModelAlias = "mock-chat"
	// DefaultGatewayUpstreamModel 是 A4 静态 Mock 模型池转发给 Worker 的默认实际模型名。
	DefaultGatewayUpstreamModel = "mock"
	// DefaultGatewayDefaultMaxTokens 是 Mock 池在省略 max_tokens 时的默认生效值（A4 工程初值）。
	DefaultGatewayDefaultMaxTokens = 512
	// DefaultGatewayMaxOutputTokens 是 Mock 池允许的最大输出上限（A4 工程初值）。
	DefaultGatewayMaxOutputTokens = 4096
	// DefaultGatewayRequestTimeout 是单个推理请求的默认总超时预算（A4 工程初值）。
	DefaultGatewayRequestTimeout = 10 * time.Second
	// DefaultGatewayStreamWriteTimeout 是 SSE 单次下游写入与 Flush 的默认等待上限（B1 工程初值，非压测结论）。
	DefaultGatewayStreamWriteTimeout = 5 * time.Second
	// DefaultGatewayMaxSSEEventBytes 是单个 SSE 事件的默认最大字节数（64 KiB，B1 工程初值，非压测结论）。
	DefaultGatewayMaxSSEEventBytes = 64 << 10
	// DefaultGatewayLocalMaxConcurrency 是本地池默认运行并发上限（C1 工程初值，非压测结论）。
	DefaultGatewayLocalMaxConcurrency = 4
	// DefaultGatewayWorkerCapacity 是 Gateway 静态登记的单 Worker 默认实例容量（C1 工程初值，部署时应与 Worker 并发上限匹配）。
	DefaultGatewayWorkerCapacity = 4
	// DiscoveryModeStatic 是默认模式：Worker 实例来自静态配置（WORKER_ADDR/WORKERS）。
	DiscoveryModeStatic = "static"
	// DiscoveryModeKubernetes 表示通过 EndpointSlice 动态发现 Worker 实例。
	DiscoveryModeKubernetes = "kubernetes"
	// DefaultGatewayK8sPortName 是 kubernetes 模式默认匹配的 Service 端口名。
	DefaultGatewayK8sPortName = "grpc"
	// DefaultGatewayLocalQueueCapacity 是本地池默认单层 FIFO 等待队列容量（C1 工程初值，0 表示显式禁用排队）。
	DefaultGatewayLocalQueueCapacity = 16
	// DefaultGatewayLocalMaxQueueWait 是本地池默认最长排队时间（C1 工程初值，须 <= 请求总预算才单独生效）。
	DefaultGatewayLocalMaxQueueWait = 2 * time.Second

	// DefaultGatewayRemoteModelAlias 是远程池的默认对外模型别名（B2 工程初值）。
	DefaultGatewayRemoteModelAlias = "remote-chat"
	// DefaultGatewayRemoteMaxConcurrency 是远程池独立的默认并发上限（B2 工程初值，非压测结论）。
	DefaultGatewayRemoteMaxConcurrency = 8
	// DefaultGatewayRemoteQueueCapacity 是远程池默认单层 FIFO 等待队列容量（C1 工程初值，0 表示显式禁用排队）。
	DefaultGatewayRemoteQueueCapacity = 16
	// DefaultGatewayRemoteMaxQueueWait 是远程池默认最长排队时间（SPEC 第 3 节初值 2s）。
	DefaultGatewayRemoteMaxQueueWait = 2 * time.Second
	// DefaultGatewayRemoteDefaultMaxTokens 是远程池省略 max_tokens 时的默认生效值（SPEC 第 3 节初值）。
	DefaultGatewayRemoteDefaultMaxTokens = 2048
	// DefaultGatewayRemoteMaxOutputTokens 是远程池允许的最大输出上限（B2 工程初值）。
	DefaultGatewayRemoteMaxOutputTokens = 4096
	// DefaultGatewayRemoteRequestTimeout 是远程池默认的端到端请求总超时预算（SPEC 第 3 节初值 14s）。
	DefaultGatewayRemoteRequestTimeout = 14 * time.Second
)

// RemotePoolConfig 保存 Gateway 直连远程 OpenAI 兼容 HTTP 模型池的启动配置。
// 注意：包含敏感字段 APIKey，禁止直接打印整个结构体到日志或错误输出。
type RemotePoolConfig struct {
	// BaseURL 为远程兼容 API 基础地址（规范化去除末尾 '/'，拼接 "/chat/completions"）。
	BaseURL string
	// APIKey 为远程上游独立 Bearer 密钥（绝不复用或透传调用方密钥）。
	APIKey string
	// ModelAlias 为远程池对外模型别名（须与本地池 ModelAlias 严格区分）。
	ModelAlias string
	// UpstreamModel 为写入远程请求体 model 字段的实际模型名。
	UpstreamModel string
	// MaxConcurrency 为远程池独立的有界并发上限（范围 [1, math.MaxInt32]，不依赖 Worker Admission）。
	MaxConcurrency int
	// QueueCapacity 为远程池单层有界 FIFO 等待队列上限（单位：等待请求数，范围 [0, 65536]，0 表示显式禁用排队）。
	QueueCapacity int
	// MaxQueueWait 为远程池单次请求的最长排队时间（默认 2s，必须 > 0）。
	MaxQueueWait time.Duration
	// DefaultMaxTokens 为远程池省略 max_tokens 时的默认输出上限。
	DefaultMaxTokens int
	// MaxOutputTokens 为远程池显式 max_tokens 的允许上限。
	MaxOutputTokens int
	// RequestTimeout 为远程池请求的端到端总超时预算（默认 14s，必须 > 0）。
	RequestTimeout time.Duration
}

// WorkerInstanceConfig 描述 Gateway 侧静态登记的单个 Worker 实例。
// ID 是 Gateway 侧调度预留与连接复用的索引身份，不要求与 Worker 进程 GetStatus.worker_id 相等。
type WorkerInstanceConfig struct {
	// ID 为静态实例稳定唯一标识（仅允许可见字母数字及 . _ -，无空白，最长 128 字节）。
	ID string
	// Addr 为经 validateDialAddr 校验的明确 gRPC 拨号地址（host:port）。
	Addr string
	// Capacity 为 Gateway 侧维护该实例 local_reserved 的最大并发上限（范围 [1, math.MaxInt32]）。
	Capacity int
}

// KubernetesDiscoveryConfig 保存通过 EndpointSlice 动态发现 Worker 的参数。
// 仅在 GatewayConfig.DiscoveryMode == DiscoveryModeKubernetes 时生效；静态模式不会读取。
type KubernetesDiscoveryConfig struct {
	// Namespace 为监听 EndpointSlice 的命名空间（DNS-1123 label）。
	Namespace string
	// Service 为目标 Service 名称（DNS-1035 label），List/Watch 按 kubernetes.io/service-name 标签过滤。
	Service string
	// PortName 为必须存在的命名 TCP 端口名（IANA_SVC_NAME），不使用 Ports[0]。
	PortName string
}

// GatewayConfig 保存 Gateway 进程的启动配置。
// 零值结构体不合法，必须通过 LoadGateway 加载并校验后使用。
// 注意：包含敏感字段 APIKey，禁止直接打印整个结构体到日志或错误输出。
type GatewayConfig struct {
	// HTTPAddr 为 Gateway HTTP 服务监听地址（host:port，默认 ":8080"）。
	HTTPAddr string
	// AdminAddr 为 Gateway 内部管理 HTTP 服务监听地址（host:port，默认 "127.0.0.1:9092"，仅内部暴露 /metrics）。
	AdminAddr string
	// MaxHandlers 为入口允许同时活跃的业务 HTTP Handler 上限（单位：个，默认 64，必须 > 0）。
	MaxHandlers int
	// APIKey 为静态 Bearer 鉴权密钥（必填，无默认值，严禁日志输出或透传至 Worker）。
	APIKey string
	// WorkerAddr 为静态 Worker gRPC 拨号地址（明确 host:port，默认 "127.0.0.1:50051"）；kubernetes 模式为空。
	WorkerAddr string
	// ModelAlias 为对外接受的静态模型别名（默认 "mock-chat"）。
	ModelAlias string
	// UpstreamModel 为下发至 Worker GenerateRequest.model 的实际模型名（默认 "mock"）。
	UpstreamModel string
	// DefaultMaxTokens 为客户端省略 max_tokens 时使用的默认输出上限（满足 0 < DefaultMaxTokens <= MaxOutputTokens）。
	DefaultMaxTokens int
	// MaxOutputTokens 为客户端显式传入 max_tokens 的允许上限（满足 <= math.MaxInt32）。
	MaxOutputTokens int
	// RequestTimeout 为从 HTTP 请求入口开始计算的端到端超时预算（默认 10s，必须 > 0）。
	RequestTimeout time.Duration
	// StreamWriteTimeout 为 SSE 流式响应单次下游写入与 Flush 的等待上限（默认 5s，必须 > 0；同时受 RequestTimeout 约束）。
	StreamWriteTimeout time.Duration
	// MaxSSEEventBytes 为单个 SSE 事件允许的最大字节数（默认 65536 字节，范围 [1, math.MaxInt32]）。
	MaxSSEEventBytes int
	// LocalMaxConcurrency 为本地模型池允许同时执行的请求上限（默认 4，范围 [1, math.MaxInt32]）。
	LocalMaxConcurrency int
	// WorkerCapacity 为 Gateway 静态登记的本地 Worker 实例容量上限（默认 4，范围 [1, math.MaxInt32]）。
	WorkerCapacity int
	// Workers 为规范化后的静态本地 Worker 实例列表（单节点旧配置与 INFERGATE_GATEWAY_WORKERS 均统一收敛于此，静态模式至少包含 1 项）。
	// kubernetes 模式为 nil，动态实例由 EndpointSlice 发现后调用 Registry.Reconcile 投递。
	Workers []WorkerInstanceConfig
	// DiscoveryMode 指定本地 Worker 实例来源："static"（默认）或 "kubernetes"，两种模式互斥。
	DiscoveryMode string
	// Kubernetes 仅在 DiscoveryMode == DiscoveryModeKubernetes 时非 nil。
	Kubernetes *KubernetesDiscoveryConfig
	// LocalQueueCapacity 为本地池单层有界 FIFO 等待队列上限（默认 16，范围 [0, 65536]，0 表示显式禁用排队）。
	LocalQueueCapacity int
	// LocalMaxQueueWait 为本地池单次请求的最长排队时间（默认 2s，必须 > 0）。
	LocalMaxQueueWait time.Duration
	// Remote 为可选远程兼容 HTTP 模型池配置；为 nil 表示仅启用本地 gRPC 池。
	Remote *RemotePoolConfig
	// OTel 保存 Gateway 进程级 OpenTelemetry Trace 配置（默认关闭，未启用时不依赖 Jaeger）。
	OTel OTelConfig
	// PProf 保存 Gateway 本地 pprof 诊断服务配置（默认关闭，启用时仅允许显式回环 IP）。
	PProf PProfConfig
}

// LoadGateway 从环境变量加载并校验 Gateway 配置。
//
// 仅读取 Gateway 自身环境变量，不受 Worker 相关环境变量影响。
// APIKey 必填且无默认值；其余字段未设置时采用内置默认值，显式空值或非法值立即报错。
// 任何错误均只指出出错字段名与原因，绝不打印完整配置或密钥原文。
func LoadGateway() (GatewayConfig, error) {
	httpAddr, err := lookupOrDefault(EnvGatewayHTTPAddr, DefaultGatewayHTTPAddr)
	if err != nil {
		return GatewayConfig{}, err
	}
	if err := validateListenAddr(EnvGatewayHTTPAddr, httpAddr); err != nil {
		return GatewayConfig{}, err
	}

	adminAddr, err := lookupOrDefault(EnvGatewayAdminAddr, DefaultGatewayAdminAddr)
	if err != nil {
		return GatewayConfig{}, err
	}
	if err := validateListenAddr(EnvGatewayAdminAddr, adminAddr); err != nil {
		return GatewayConfig{}, err
	}
	if canonicalListenAddr(httpAddr) == canonicalListenAddr(adminAddr) {
		return GatewayConfig{}, fmt.Errorf("%s must not be identical to %s", EnvGatewayAdminAddr, EnvGatewayHTTPAddr)
	}

	maxHandlersRaw, err := lookupOrDefault(EnvGatewayMaxHandlers, strconv.Itoa(DefaultGatewayMaxHandlers))
	if err != nil {
		return GatewayConfig{}, err
	}
	maxHandlers, err := parsePositiveInt(EnvGatewayMaxHandlers, maxHandlersRaw)
	if err != nil {
		return GatewayConfig{}, err
	}

	apiKey, err := lookupRequired(EnvGatewayAPIKey)
	if err != nil {
		return GatewayConfig{}, err
	}
	if err := validateAPIKey(EnvGatewayAPIKey, apiKey); err != nil {
		return GatewayConfig{}, err
	}

	discoveryMode, err := loadDiscoveryMode()
	if err != nil {
		return GatewayConfig{}, err
	}
	workers, workerAddr, workerCap, err := loadWorkers(discoveryMode)
	if err != nil {
		return GatewayConfig{}, err
	}
	kubernetesDiscovery, err := loadKubernetesDiscovery(discoveryMode)
	if err != nil {
		return GatewayConfig{}, err
	}

	modelAlias, err := lookupOrDefault(EnvGatewayModelAlias, DefaultGatewayModelAlias)
	if err != nil {
		return GatewayConfig{}, err
	}
	if err := validateModelName(EnvGatewayModelAlias, modelAlias); err != nil {
		return GatewayConfig{}, err
	}

	upstreamModel, err := lookupOrDefault(EnvGatewayUpstreamModel, DefaultGatewayUpstreamModel)
	if err != nil {
		return GatewayConfig{}, err
	}
	if err := validateModelName(EnvGatewayUpstreamModel, upstreamModel); err != nil {
		return GatewayConfig{}, err
	}

	defaultMaxTokensRaw, err := lookupOrDefault(EnvGatewayDefaultMaxTokens, strconv.Itoa(DefaultGatewayDefaultMaxTokens))
	if err != nil {
		return GatewayConfig{}, err
	}
	defaultMaxTokens, err := parsePositiveInt(EnvGatewayDefaultMaxTokens, defaultMaxTokensRaw)
	if err != nil {
		return GatewayConfig{}, err
	}
	if defaultMaxTokens > math.MaxInt32 {
		return GatewayConfig{}, fmt.Errorf("%s: must not exceed %d", EnvGatewayDefaultMaxTokens, math.MaxInt32)
	}

	maxOutputTokensRaw, err := lookupOrDefault(EnvGatewayMaxOutputTokens, strconv.Itoa(DefaultGatewayMaxOutputTokens))
	if err != nil {
		return GatewayConfig{}, err
	}
	maxOutputTokens, err := parsePositiveInt(EnvGatewayMaxOutputTokens, maxOutputTokensRaw)
	if err != nil {
		return GatewayConfig{}, err
	}
	if maxOutputTokens > math.MaxInt32 {
		return GatewayConfig{}, fmt.Errorf("%s: must not exceed %d", EnvGatewayMaxOutputTokens, math.MaxInt32)
	}
	if defaultMaxTokens > maxOutputTokens {
		return GatewayConfig{}, fmt.Errorf("%s must not exceed %s", EnvGatewayDefaultMaxTokens, EnvGatewayMaxOutputTokens)
	}

	requestTimeoutRaw, err := lookupOrDefault(EnvGatewayRequestTimeout, DefaultGatewayRequestTimeout.String())
	if err != nil {
		return GatewayConfig{}, err
	}
	requestTimeout, err := parsePositiveDuration(EnvGatewayRequestTimeout, requestTimeoutRaw)
	if err != nil {
		return GatewayConfig{}, err
	}

	streamWriteTimeoutRaw, err := lookupOrDefault(EnvGatewayStreamWriteTimeout, DefaultGatewayStreamWriteTimeout.String())
	if err != nil {
		return GatewayConfig{}, err
	}
	streamWriteTimeout, err := parsePositiveDuration(EnvGatewayStreamWriteTimeout, streamWriteTimeoutRaw)
	if err != nil {
		return GatewayConfig{}, err
	}

	maxSSEEventBytesRaw, err := lookupOrDefault(EnvGatewayMaxSSEEventBytes, strconv.Itoa(DefaultGatewayMaxSSEEventBytes))
	if err != nil {
		return GatewayConfig{}, err
	}
	maxSSEEventBytes, err := parsePositiveInt(EnvGatewayMaxSSEEventBytes, maxSSEEventBytesRaw)
	if err != nil {
		return GatewayConfig{}, err
	}
	if maxSSEEventBytes > math.MaxInt32 {
		return GatewayConfig{}, fmt.Errorf("%s: must not exceed %d", EnvGatewayMaxSSEEventBytes, math.MaxInt32)
	}

	localMaxConcRaw, err := lookupOrDefault(EnvGatewayLocalMaxConcurrency, strconv.Itoa(DefaultGatewayLocalMaxConcurrency))
	if err != nil {
		return GatewayConfig{}, err
	}
	localMaxConc, err := parsePositiveInt(EnvGatewayLocalMaxConcurrency, localMaxConcRaw)
	if err != nil {
		return GatewayConfig{}, err
	}
	if localMaxConc > math.MaxInt32 {
		return GatewayConfig{}, fmt.Errorf("%s: must not exceed %d", EnvGatewayLocalMaxConcurrency, math.MaxInt32)
	}

	localQueueCapRaw, err := lookupOrDefault(EnvGatewayLocalQueueCapacity, strconv.Itoa(DefaultGatewayLocalQueueCapacity))
	if err != nil {
		return GatewayConfig{}, err
	}
	localQueueCap, err := parseBoundedNonNegativeInt(EnvGatewayLocalQueueCapacity, localQueueCapRaw, MaxGatewayQueueCapacity)
	if err != nil {
		return GatewayConfig{}, err
	}

	localMaxQueueWaitRaw, err := lookupOrDefault(EnvGatewayLocalMaxQueueWait, DefaultGatewayLocalMaxQueueWait.String())
	if err != nil {
		return GatewayConfig{}, err
	}
	localMaxQueueWait, err := parsePositiveDuration(EnvGatewayLocalMaxQueueWait, localMaxQueueWaitRaw)
	if err != nil {
		return GatewayConfig{}, err
	}

	remoteCfg, err := loadOptionalRemotePool(modelAlias, apiKey)
	if err != nil {
		return GatewayConfig{}, err
	}

	otelCfg, err := loadOTelConfig("infergate-gateway")
	if err != nil {
		return GatewayConfig{}, err
	}

	pprofCfg, err := loadPProfConfig(EnvGatewayPProfEnabled, EnvGatewayPProfAddr, DefaultGatewayPProfEnabled, DefaultGatewayPProfAddr)
	if err != nil {
		return GatewayConfig{}, err
	}
	if pprofCfg.Enabled {
		if listenAddrsConflict(pprofCfg.Addr, httpAddr) {
			return GatewayConfig{}, fmt.Errorf("%s must not conflict with %s", EnvGatewayPProfAddr, EnvGatewayHTTPAddr)
		}
		if listenAddrsConflict(pprofCfg.Addr, adminAddr) {
			return GatewayConfig{}, fmt.Errorf("%s must not conflict with %s", EnvGatewayPProfAddr, EnvGatewayAdminAddr)
		}
	}

	return GatewayConfig{
		HTTPAddr:            httpAddr,
		AdminAddr:           adminAddr,
		MaxHandlers:         maxHandlers,
		APIKey:              apiKey,
		WorkerAddr:          workerAddr,
		ModelAlias:          modelAlias,
		UpstreamModel:       upstreamModel,
		DefaultMaxTokens:    defaultMaxTokens,
		MaxOutputTokens:     maxOutputTokens,
		RequestTimeout:      requestTimeout,
		StreamWriteTimeout:  streamWriteTimeout,
		MaxSSEEventBytes:    maxSSEEventBytes,
		LocalMaxConcurrency: localMaxConc,
		WorkerCapacity:      workerCap,
		Workers:             workers,
		DiscoveryMode:       discoveryMode,
		Kubernetes:          kubernetesDiscovery,
		LocalQueueCapacity:  localQueueCap,
		LocalMaxQueueWait:   localMaxQueueWait,
		Remote:              remoteCfg,
		OTel:                otelCfg,
		PProf:               pprofCfg,
	}, nil
}

// loadOptionalRemotePool 加载并校验可选的远程 OpenAI 兼容池配置。
// 只要任一 INFERGATE_GATEWAY_REMOTE_* 环境变量存在，即视为启用远程池并强制校验全部必填与边界项，
// 防止因遗漏 BASE_URL 或 API_KEY 导致配置被静默忽略；同时拒绝与本地池别名冲突或复用 Gateway 对外密钥。
func loadOptionalRemotePool(localAlias, gatewayAPIKey string) (*RemotePoolConfig, error) {
	remoteKeys := []string{
		EnvGatewayRemoteBaseURL,
		EnvGatewayRemoteAPIKey,
		EnvGatewayRemoteModelAlias,
		EnvGatewayRemoteUpstreamModel,
		EnvGatewayRemoteMaxConcurrency,
		EnvGatewayRemoteQueueCapacity,
		EnvGatewayRemoteMaxQueueWait,
		EnvGatewayRemoteDefaultMaxTokens,
		EnvGatewayRemoteMaxOutputTokens,
		EnvGatewayRemoteRequestTimeout,
	}
	anySet := false
	for _, k := range remoteKeys {
		if _, ok := os.LookupEnv(k); ok {
			anySet = true
			break
		}
	}
	if !anySet {
		return nil, nil
	}

	baseURLRaw, err := lookupRequired(EnvGatewayRemoteBaseURL)
	if err != nil {
		return nil, err
	}
	baseURL, err := validateHTTPBaseURL(EnvGatewayRemoteBaseURL, baseURLRaw)
	if err != nil {
		return nil, err
	}

	apiKey, err := lookupRequired(EnvGatewayRemoteAPIKey)
	if err != nil {
		return nil, err
	}
	if err := validateAPIKey(EnvGatewayRemoteAPIKey, apiKey); err != nil {
		return nil, err
	}
	// 严格执行网关对外密钥与远程上游密钥分离：禁止把 Gateway 客户端 API Key 复用为远程上游凭据，
	// 比较过程使用常量时间比较且报错绝不回显任意密钥原文。
	if subtle.ConstantTimeCompare([]byte(apiKey), []byte(gatewayAPIKey)) == 1 {
		return nil, fmt.Errorf("%s must not reuse %s", EnvGatewayRemoteAPIKey, EnvGatewayAPIKey)
	}

	alias, err := lookupOrDefault(EnvGatewayRemoteModelAlias, DefaultGatewayRemoteModelAlias)
	if err != nil {
		return nil, err
	}
	if err := validateModelName(EnvGatewayRemoteModelAlias, alias); err != nil {
		return nil, err
	}
	if alias == localAlias {
		return nil, fmt.Errorf("%s must not duplicate %s", EnvGatewayRemoteModelAlias, EnvGatewayModelAlias)
	}

	upstreamModel, err := lookupRequired(EnvGatewayRemoteUpstreamModel)
	if err != nil {
		return nil, err
	}
	if err := validateModelName(EnvGatewayRemoteUpstreamModel, upstreamModel); err != nil {
		return nil, err
	}

	maxConcRaw, err := lookupOrDefault(EnvGatewayRemoteMaxConcurrency, strconv.Itoa(DefaultGatewayRemoteMaxConcurrency))
	if err != nil {
		return nil, err
	}
	maxConc, err := parsePositiveInt(EnvGatewayRemoteMaxConcurrency, maxConcRaw)
	if err != nil {
		return nil, err
	}
	if maxConc > math.MaxInt32 {
		return nil, fmt.Errorf("%s: must not exceed %d", EnvGatewayRemoteMaxConcurrency, math.MaxInt32)
	}

	remoteQueueCapRaw, err := lookupOrDefault(EnvGatewayRemoteQueueCapacity, strconv.Itoa(DefaultGatewayRemoteQueueCapacity))
	if err != nil {
		return nil, err
	}
	remoteQueueCap, err := parseBoundedNonNegativeInt(EnvGatewayRemoteQueueCapacity, remoteQueueCapRaw, MaxGatewayQueueCapacity)
	if err != nil {
		return nil, err
	}

	remoteMaxQueueWaitRaw, err := lookupOrDefault(EnvGatewayRemoteMaxQueueWait, DefaultGatewayRemoteMaxQueueWait.String())
	if err != nil {
		return nil, err
	}
	remoteMaxQueueWait, err := parsePositiveDuration(EnvGatewayRemoteMaxQueueWait, remoteMaxQueueWaitRaw)
	if err != nil {
		return nil, err
	}

	defaultMaxTokensRaw, err := lookupOrDefault(EnvGatewayRemoteDefaultMaxTokens, strconv.Itoa(DefaultGatewayRemoteDefaultMaxTokens))
	if err != nil {
		return nil, err
	}
	defaultMaxTokens, err := parsePositiveInt(EnvGatewayRemoteDefaultMaxTokens, defaultMaxTokensRaw)
	if err != nil {
		return nil, err
	}
	if defaultMaxTokens > math.MaxInt32 {
		return nil, fmt.Errorf("%s: must not exceed %d", EnvGatewayRemoteDefaultMaxTokens, math.MaxInt32)
	}

	maxOutputTokensRaw, err := lookupOrDefault(EnvGatewayRemoteMaxOutputTokens, strconv.Itoa(DefaultGatewayRemoteMaxOutputTokens))
	if err != nil {
		return nil, err
	}
	maxOutputTokens, err := parsePositiveInt(EnvGatewayRemoteMaxOutputTokens, maxOutputTokensRaw)
	if err != nil {
		return nil, err
	}
	if maxOutputTokens > math.MaxInt32 {
		return nil, fmt.Errorf("%s: must not exceed %d", EnvGatewayRemoteMaxOutputTokens, math.MaxInt32)
	}
	if defaultMaxTokens > maxOutputTokens {
		return nil, fmt.Errorf("%s must not exceed %s", EnvGatewayRemoteDefaultMaxTokens, EnvGatewayRemoteMaxOutputTokens)
	}

	reqTimeoutRaw, err := lookupOrDefault(EnvGatewayRemoteRequestTimeout, DefaultGatewayRemoteRequestTimeout.String())
	if err != nil {
		return nil, err
	}
	reqTimeout, err := parsePositiveDuration(EnvGatewayRemoteRequestTimeout, reqTimeoutRaw)
	if err != nil {
		return nil, err
	}

	return &RemotePoolConfig{
		BaseURL:          baseURL,
		APIKey:           apiKey,
		ModelAlias:       alias,
		UpstreamModel:    upstreamModel,
		MaxConcurrency:   maxConc,
		QueueCapacity:    remoteQueueCap,
		MaxQueueWait:     remoteMaxQueueWait,
		DefaultMaxTokens: defaultMaxTokens,
		MaxOutputTokens:  maxOutputTokens,
		RequestTimeout:   reqTimeout,
	}, nil
}

type rawWorkerInstanceConfig struct {
	ID       *string          `json:"id"`
	Addr     *string          `json:"addr"`
	Capacity *json.RawMessage `json:"capacity"`
}

// loadDiscoveryMode 读取并校验本地 Worker 实例来源；未设置时为 static。
func loadDiscoveryMode() (string, error) {
	mode, err := lookupOrDefault(EnvGatewayDiscoveryMode, DiscoveryModeStatic)
	if err != nil {
		return "", err
	}
	switch mode {
	case DiscoveryModeStatic, DiscoveryModeKubernetes:
		return mode, nil
	default:
		return "", fmt.Errorf("%s: must be %q or %q", EnvGatewayDiscoveryMode, DiscoveryModeStatic, DiscoveryModeKubernetes)
	}
}

// loadWorkers 按发现模式解析实例配置：
//   - static：沿用 loadStaticWorkers 的完整校验；
//   - kubernetes：拒绝显式静态实例/地址配置，保留 WORKER_CAPACITY 作为每个发现实例的容量。
func loadWorkers(discoveryMode string) ([]WorkerInstanceConfig, string, int, error) {
	if discoveryMode != DiscoveryModeKubernetes {
		return loadStaticWorkers()
	}
	if _, ok := os.LookupEnv(EnvGatewayWorkers); ok {
		return nil, "", 0, fmt.Errorf("%s: must not be set when %s=%q", EnvGatewayWorkers, EnvGatewayDiscoveryMode, DiscoveryModeKubernetes)
	}
	if _, ok := os.LookupEnv(EnvGatewayWorkerAddr); ok {
		return nil, "", 0, fmt.Errorf("%s: must not be set when %s=%q", EnvGatewayWorkerAddr, EnvGatewayDiscoveryMode, DiscoveryModeKubernetes)
	}
	workerCapRaw, err := lookupOrDefault(EnvGatewayWorkerCapacity, strconv.Itoa(DefaultGatewayWorkerCapacity))
	if err != nil {
		return nil, "", 0, err
	}
	workerCap, err := parsePositiveInt(EnvGatewayWorkerCapacity, workerCapRaw)
	if err != nil {
		return nil, "", 0, err
	}
	if workerCap > math.MaxInt32 {
		return nil, "", 0, fmt.Errorf("%s: must not exceed %d", EnvGatewayWorkerCapacity, math.MaxInt32)
	}
	return nil, "", workerCap, nil
}

// loadKubernetesDiscovery 按发现模式解析 EndpointSlice 配置，并强制两种模式的专用变量互斥。
// 静态模式下任何 INFERGATE_GATEWAY_K8S_* 变量都视为误配置而拒绝，避免被静默忽略。
func loadKubernetesDiscovery(discoveryMode string) (*KubernetesDiscoveryConfig, error) {
	if discoveryMode != DiscoveryModeKubernetes {
		for _, key := range []string{EnvGatewayK8sNamespace, EnvGatewayK8sService, EnvGatewayK8sPortName} {
			if _, ok := os.LookupEnv(key); ok {
				return nil, fmt.Errorf("%s: only valid when %s=%q", key, EnvGatewayDiscoveryMode, DiscoveryModeKubernetes)
			}
		}
		return nil, nil
	}
	namespace, err := lookupRequired(EnvGatewayK8sNamespace)
	if err != nil {
		return nil, err
	}
	service, err := lookupRequired(EnvGatewayK8sService)
	if err != nil {
		return nil, err
	}
	portName, err := lookupOrDefault(EnvGatewayK8sPortName, DefaultGatewayK8sPortName)
	if err != nil {
		return nil, err
	}
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return nil, fmt.Errorf("%s: %s", EnvGatewayK8sNamespace, strings.Join(errs, "; "))
	}
	if errs := validation.IsDNS1035Label(service); len(errs) > 0 {
		return nil, fmt.Errorf("%s: %s", EnvGatewayK8sService, strings.Join(errs, "; "))
	}
	if errs := validation.IsValidPortName(portName); len(errs) > 0 {
		return nil, fmt.Errorf("%s: %s", EnvGatewayK8sPortName, strings.Join(errs, "; "))
	}
	return &KubernetesDiscoveryConfig{Namespace: namespace, Service: service, PortName: portName}, nil
}

// loadStaticWorkers 统一解析静态本地 Worker 列表：
//   - 未设置 INFERGATE_GATEWAY_WORKERS 时，兼容 A4/C1 旧单节点环境变量
//     INFERGATE_GATEWAY_WORKER_ADDR + INFERGATE_GATEWAY_WORKER_CAPACITY 并转换为单元素列表；
//   - 显式设置 INFERGATE_GATEWAY_WORKERS 时，禁止与旧单节点变量同时显式设置（使用 os.LookupEnv
//     严格区分未设置与默认值），并严格校验 JSON 数组、未知字段、尾随数据、唯一 ID、
//     规范化去重地址与正整数容量；任何报错均绝不回显原始 JSON 片段。
func loadStaticWorkers() ([]WorkerInstanceConfig, string, int, error) {
	rawWorkers, hasWorkers := os.LookupEnv(EnvGatewayWorkers)
	_, hasLegacyAddr := os.LookupEnv(EnvGatewayWorkerAddr)
	_, hasLegacyCap := os.LookupEnv(EnvGatewayWorkerCapacity)

	if hasWorkers {
		if hasLegacyAddr || hasLegacyCap {
			return nil, "", 0, fmt.Errorf(
				"%s: must not be combined with legacy %s or %s",
				EnvGatewayWorkers, EnvGatewayWorkerAddr, EnvGatewayWorkerCapacity,
			)
		}
		if strings.TrimSpace(rawWorkers) == "" {
			return nil, "", 0, fmt.Errorf("%s: must not be empty", EnvGatewayWorkers)
		}
		workers, err := parseStaticWorkersJSON(rawWorkers)
		if err != nil {
			return nil, "", 0, err
		}
		return workers, workers[0].Addr, workers[0].Capacity, nil
	}

	workerAddr, err := lookupOrDefault(EnvGatewayWorkerAddr, DefaultGatewayWorkerAddr)
	if err != nil {
		return nil, "", 0, err
	}
	if err := validateDialAddr(EnvGatewayWorkerAddr, workerAddr); err != nil {
		return nil, "", 0, err
	}

	workerCapRaw, err := lookupOrDefault(EnvGatewayWorkerCapacity, strconv.Itoa(DefaultGatewayWorkerCapacity))
	if err != nil {
		return nil, "", 0, err
	}
	workerCap, err := parsePositiveInt(EnvGatewayWorkerCapacity, workerCapRaw)
	if err != nil {
		return nil, "", 0, err
	}
	if workerCap > math.MaxInt32 {
		return nil, "", 0, fmt.Errorf("%s: must not exceed %d", EnvGatewayWorkerCapacity, math.MaxInt32)
	}

	workers := []WorkerInstanceConfig{
		{
			ID:       "static-worker:" + workerAddr,
			Addr:     workerAddr,
			Capacity: workerCap,
		},
	}
	return workers, workerAddr, workerCap, nil
}

func parseStaticWorkersJSON(raw string) ([]WorkerInstanceConfig, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed[0] != '[' {
		return nil, fmt.Errorf("%s: must be a non-empty JSON array", EnvGatewayWorkers)
	}

	dec := json.NewDecoder(bytes.NewBufferString(raw))
	dec.DisallowUnknownFields()

	var items []*rawWorkerInstanceConfig
	if err := dec.Decode(&items); err != nil {
		// 严禁把 dec.Decode 的原始错误直接 %w 透出，避免未知字段名或非法片段泄露原始配置文本。
		return nil, fmt.Errorf("%s: invalid worker list JSON (must be array of {id, addr, capacity} without unknown fields)", EnvGatewayWorkers)
	}

	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("%s: must contain only a single JSON array without trailing data", EnvGatewayWorkers)
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("%s: must contain at least one worker instance", EnvGatewayWorkers)
	}

	seenIDs := make(map[string]struct{}, len(items))
	seenAddrs := make(map[string]struct{}, len(items))
	out := make([]WorkerInstanceConfig, 0, len(items))

	for i, item := range items {
		if item == nil {
			return nil, fmt.Errorf("%s[%d]: worker entry must be a JSON object", EnvGatewayWorkers, i)
		}
		if item.ID == nil {
			return nil, fmt.Errorf("%s[%d].id: is required", EnvGatewayWorkers, i)
		}
		if err := validateStaticWorkerID(fmt.Sprintf("%s[%d].id", EnvGatewayWorkers, i), *item.ID); err != nil {
			return nil, err
		}
		if _, dup := seenIDs[*item.ID]; dup {
			return nil, fmt.Errorf("%s[%d].id: duplicate worker id", EnvGatewayWorkers, i)
		}
		seenIDs[*item.ID] = struct{}{}

		if item.Addr == nil {
			return nil, fmt.Errorf("%s[%d].addr: is required", EnvGatewayWorkers, i)
		}
		if err := validateDialAddr(fmt.Sprintf("%s[%d].addr", EnvGatewayWorkers, i), *item.Addr); err != nil {
			return nil, err
		}
		canonAddr := canonicalListenAddr(*item.Addr)
		if _, dup := seenAddrs[canonAddr]; dup {
			return nil, fmt.Errorf("%s[%d].addr: duplicate normalized worker address", EnvGatewayWorkers, i)
		}
		seenAddrs[canonAddr] = struct{}{}

		if item.Capacity == nil {
			return nil, fmt.Errorf("%s[%d].capacity: is required", EnvGatewayWorkers, i)
		}
		capRaw := strings.TrimSpace(string(*item.Capacity))
		capVal, err := parsePositiveInt(fmt.Sprintf("%s[%d].capacity", EnvGatewayWorkers, i), capRaw)
		if err != nil {
			return nil, err
		}
		if capVal > math.MaxInt32 {
			return nil, fmt.Errorf("%s[%d].capacity: must not exceed %d", EnvGatewayWorkers, i, math.MaxInt32)
		}

		out = append(out, WorkerInstanceConfig{
			ID:       *item.ID,
			Addr:     *item.Addr,
			Capacity: capVal,
		})
	}

	return out, nil
}

// validateStaticWorkerID 校验静态 Worker 索引 ID：非空、最长 128 字节、仅允许 ASCII 字母数字及 '.', '_', '-'，
// 且首字符必须为字母或数字，防止空白、控制字符或歧义分隔符进入调度与连接索引。
func validateStaticWorkerID(field, id string) error {
	if id == "" || len(id) > 128 {
		return fmt.Errorf("%s: must be 1 to 128 characters", field)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlphaNum {
			return fmt.Errorf("%s: must start with an ASCII letter or digit", field)
		}
		if !isAlphaNum && c != '-' && c != '_' && c != '.' {
			return fmt.Errorf("%s: must contain only ASCII letters, digits, '.', '_', or '-'", field)
		}
	}
	return nil
}
