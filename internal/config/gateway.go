package config

import (
	"crypto/subtle"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

// Gateway 配置环境变量名与内置默认值。
const (
	// EnvGatewayHTTPAddr 指定 Gateway 对外 HTTP 监听地址。
	EnvGatewayHTTPAddr = "INFERGATE_GATEWAY_HTTP_ADDR"
	// EnvGatewayMaxHandlers 指定 Gateway 入口活跃 HTTP Handler 上限（单位：个）。
	EnvGatewayMaxHandlers = "INFERGATE_GATEWAY_MAX_HANDLERS"
	// EnvGatewayAPIKey 指定 Gateway 静态 Bearer 鉴权密钥（必填，禁止内置默认密钥）。
	EnvGatewayAPIKey = "INFERGATE_GATEWAY_API_KEY"
	// EnvGatewayWorkerAddr 指定 A4 静态单个 Worker 的 gRPC 拨号目标地址（host:port）。
	EnvGatewayWorkerAddr = "INFERGATE_GATEWAY_WORKER_ADDR"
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

// GatewayConfig 保存 Gateway 进程的启动配置。
// 零值结构体不合法，必须通过 LoadGateway 加载并校验后使用。
// 注意：包含敏感字段 APIKey，禁止直接打印整个结构体到日志或错误输出。
type GatewayConfig struct {
	// HTTPAddr 为 Gateway HTTP 服务监听地址（host:port，默认 ":8080"）。
	HTTPAddr string
	// MaxHandlers 为入口允许同时活跃的业务 HTTP Handler 上限（单位：个，默认 64，必须 > 0）。
	MaxHandlers int
	// APIKey 为静态 Bearer 鉴权密钥（必填，无默认值，严禁日志输出或透传至 Worker）。
	APIKey string
	// WorkerAddr 为静态 Worker gRPC 拨号地址（明确 host:port，默认 "127.0.0.1:50051"）。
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
	// LocalQueueCapacity 为本地池单层有界 FIFO 等待队列上限（默认 16，范围 [0, 65536]，0 表示显式禁用排队）。
	LocalQueueCapacity int
	// LocalMaxQueueWait 为本地池单次请求的最长排队时间（默认 2s，必须 > 0）。
	LocalMaxQueueWait time.Duration
	// Remote 为可选远程兼容 HTTP 模型池配置；为 nil 表示仅启用本地 gRPC 池。
	Remote *RemotePoolConfig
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

	workerAddr, err := lookupOrDefault(EnvGatewayWorkerAddr, DefaultGatewayWorkerAddr)
	if err != nil {
		return GatewayConfig{}, err
	}
	if err := validateDialAddr(EnvGatewayWorkerAddr, workerAddr); err != nil {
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

	workerCapRaw, err := lookupOrDefault(EnvGatewayWorkerCapacity, strconv.Itoa(DefaultGatewayWorkerCapacity))
	if err != nil {
		return GatewayConfig{}, err
	}
	workerCap, err := parsePositiveInt(EnvGatewayWorkerCapacity, workerCapRaw)
	if err != nil {
		return GatewayConfig{}, err
	}
	if workerCap > math.MaxInt32 {
		return GatewayConfig{}, fmt.Errorf("%s: must not exceed %d", EnvGatewayWorkerCapacity, math.MaxInt32)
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

	return GatewayConfig{
		HTTPAddr:            httpAddr,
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
		LocalQueueCapacity:  localQueueCap,
		LocalMaxQueueWait:   localMaxQueueWait,
		Remote:              remoteCfg,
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
