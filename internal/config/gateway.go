package config

import "strconv"

// Gateway 配置环境变量名与内置默认值。
const (
	// EnvGatewayHTTPAddr 指定 Gateway 对外 HTTP 监听地址。
	EnvGatewayHTTPAddr = "INFERGATE_GATEWAY_HTTP_ADDR"
	// EnvGatewayMaxHandlers 指定 Gateway 入口活跃 HTTP Handler 上限（单位：个）。
	EnvGatewayMaxHandlers = "INFERGATE_GATEWAY_MAX_HANDLERS"

	// DefaultGatewayHTTPAddr 是 Gateway HTTP 服务的默认监听地址。
	DefaultGatewayHTTPAddr = ":8080"
	// DefaultGatewayMaxHandlers 是 Gateway 入口并发 Handler 的默认上限（单位：个）。
	DefaultGatewayMaxHandlers = 64
)

// GatewayConfig 保存 Gateway 进程的启动配置。
// 零值结构体不合法，必须通过 LoadGateway 加载并校验后使用。
type GatewayConfig struct {
	// HTTPAddr 为 Gateway HTTP 服务监听地址（host:port，默认 ":8080"）。
	HTTPAddr string
	// MaxHandlers 为入口允许同时活跃的 HTTP Handler 上限（单位：个，默认 64，必须 > 0）。
	// A1 阶段仅做启动期校验，不提前接入实际限流；启动时即校验可在部署配置出错时快速失败，
	// 防止在接入入口限流与调度器（C1）前掩盖无效容量参数。
	MaxHandlers int
}

// LoadGateway 从环境变量加载并校验 Gateway 配置。
//
// 仅读取 Gateway 自身环境变量，不受 Worker 相关环境变量影响。
// 若任意配置缺失则使用默认值；若显式为空或非法，返回明确指出字段名的错误。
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

	return GatewayConfig{
		HTTPAddr:    httpAddr,
		MaxHandlers: maxHandlers,
	}, nil
}
