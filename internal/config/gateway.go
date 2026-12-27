package config

import (
	"fmt"
	"math"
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
)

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

	return GatewayConfig{
		HTTPAddr:         httpAddr,
		MaxHandlers:      maxHandlers,
		APIKey:           apiKey,
		WorkerAddr:       workerAddr,
		ModelAlias:       modelAlias,
		UpstreamModel:    upstreamModel,
		DefaultMaxTokens: defaultMaxTokens,
		MaxOutputTokens:  maxOutputTokens,
		RequestTimeout:   requestTimeout,
	}, nil
}
