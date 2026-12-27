package config

import (
	"fmt"
	"math"
	"strconv"
)

// Worker 配置环境变量名与内置默认值。
const (
	// EnvWorkerAdminAddr 指定 Worker 管理 HTTP 监听地址（提供 /healthz 等管理端点）。
	EnvWorkerAdminAddr = "INFERGATE_WORKER_ADMIN_ADDR"
	// EnvWorkerGRPCAddr 指定 Worker 内部 gRPC 监听地址（A1 仅校验，A3 实际启动监听）。
	EnvWorkerGRPCAddr = "INFERGATE_WORKER_GRPC_ADDR"
	// EnvWorkerMaxConcurrency 指定单个 Worker 实例的本地硬并发上限（单位：请求数）。
	EnvWorkerMaxConcurrency = "INFERGATE_WORKER_MAX_CONCURRENCY"

	// DefaultWorkerAdminAddr 是 Worker 管理 HTTP 的默认监听地址。
	DefaultWorkerAdminAddr = ":9091"
	// DefaultWorkerGRPCAddr 是 Worker 内部 gRPC 的默认监听地址。
	DefaultWorkerGRPCAddr = ":50051"
	// DefaultWorkerMaxConcurrency 是单个 Worker 实例的默认并发上限（单位：请求数）。
	DefaultWorkerMaxConcurrency = 4
)

// WorkerConfig 保存 Worker 进程的启动配置。
// 零值结构体不合法，必须通过 LoadWorker 加载并校验后使用。
type WorkerConfig struct {
	// AdminAddr 为 Worker 管理 HTTP 服务监听地址（host:port，默认 ":9091"）。
	AdminAddr string
	// GRPCAddr 为 Worker 内部 gRPC 服务监听地址（host:port，默认 ":50051"）。
	// A1 阶段尚未引入 Protobuf 与 gRPC 服务，因此只做格式校验和端口冲突检查而不实际监听，
	// 这样既避免提前构建未来阶段框架，又能在部署清单配错 gRPC 地址时立刻暴露问题。
	GRPCAddr string
	// MaxConcurrency 为单实例本地硬并发执行上限（单位：请求数，默认 4，范围 [1, math.MaxInt32]）。
	// A2 协议 StatusResponse.max_concurrency 为 int32，因此启动期即限制在 int32 正整数范围内，
	// 防止 64 位平台上发生静默截断，且准入组件采用计数器而非按容量预分配切片，避免大值耗尽内存。
	MaxConcurrency int
}

// LoadWorker 从环境变量加载并校验 Worker 配置。
//
// 仅读取 Worker 自身环境变量，不受 Gateway 相关环境变量影响。
// 若管理 HTTP 地址与 gRPC 地址指向完全相同的监听端点，会直接拒绝启动。
func LoadWorker() (WorkerConfig, error) {
	adminAddr, err := lookupOrDefault(EnvWorkerAdminAddr, DefaultWorkerAdminAddr)
	if err != nil {
		return WorkerConfig{}, err
	}
	if err := validateListenAddr(EnvWorkerAdminAddr, adminAddr); err != nil {
		return WorkerConfig{}, err
	}

	grpcAddr, err := lookupOrDefault(EnvWorkerGRPCAddr, DefaultWorkerGRPCAddr)
	if err != nil {
		return WorkerConfig{}, err
	}
	if err := validateListenAddr(EnvWorkerGRPCAddr, grpcAddr); err != nil {
		return WorkerConfig{}, err
	}

	if canonicalListenAddr(adminAddr) == canonicalListenAddr(grpcAddr) {
		return WorkerConfig{}, fmt.Errorf("%s and %s must not use the same listen address", EnvWorkerAdminAddr, EnvWorkerGRPCAddr)
	}

	maxConcurrencyRaw, err := lookupOrDefault(EnvWorkerMaxConcurrency, strconv.Itoa(DefaultWorkerMaxConcurrency))
	if err != nil {
		return WorkerConfig{}, err
	}
	maxConcurrency, err := parsePositiveInt(EnvWorkerMaxConcurrency, maxConcurrencyRaw)
	if err != nil {
		return WorkerConfig{}, err
	}
	if maxConcurrency > math.MaxInt32 {
		return WorkerConfig{}, fmt.Errorf("%s: must not exceed %d", EnvWorkerMaxConcurrency, math.MaxInt32)
	}

	return WorkerConfig{
		AdminAddr:      adminAddr,
		GRPCAddr:       grpcAddr,
		MaxConcurrency: maxConcurrency,
	}, nil
}
