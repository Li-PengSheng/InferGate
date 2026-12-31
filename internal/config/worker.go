package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// Worker 配置环境变量名与内置默认值。
const (
	// EnvWorkerAdminAddr 指定 Worker 管理 HTTP 监听地址（提供 /healthz、/readyz、/metrics 与仅接受回环请求的 /drain）。
	EnvWorkerAdminAddr = "INFERGATE_WORKER_ADMIN_ADDR"
	// EnvWorkerGRPCAddr 指定 Worker 内部 gRPC 监听地址。
	EnvWorkerGRPCAddr = "INFERGATE_WORKER_GRPC_ADDR"
	// EnvWorkerMaxConcurrency 指定单个 Worker 实例的本地硬并发上限（单位：请求数）。
	EnvWorkerMaxConcurrency = "INFERGATE_WORKER_MAX_CONCURRENCY"
	// EnvWorkerMockDelay 指定 Mock 执行器的单次模拟推理时延（Go duration 格式，如 "0s"、"100ms"、"1s"）。
	EnvWorkerMockDelay = "INFERGATE_WORKER_MOCK_DELAY"
	// EnvWorkerID 指定 Worker 实例的稳定唯一标识；未设置时在启动期生成一次本地默认标识。
	EnvWorkerID = "INFERGATE_WORKER_ID"
	// EnvWorkerShutdownTimeout 指定收到 SIGINT/SIGTERM 后 HTTP 与 gRPC 共享的排空停机预算。
	EnvWorkerShutdownTimeout = "INFERGATE_WORKER_SHUTDOWN_TIMEOUT"
	// EnvWorkerBackend 指定当前 Worker 进程启用的执行器类型（"mock" 或 "ollama"，单进程仅启用一种）。
	EnvWorkerBackend = "INFERGATE_WORKER_BACKEND"
	// EnvWorkerOllamaBaseURL 指定 Ollama 本地模型服务的 HTTP 基础地址（如 "http://127.0.0.1:11434"）。
	EnvWorkerOllamaBaseURL = "INFERGATE_WORKER_OLLAMA_BASE_URL"
	// EnvWorkerOllamaNumThread 指定 Ollama 单次 CPU 推理请求的线程数（options.num_thread，单位：线程数；未设置时省略该字段）。
	// 注意：该项控制 Ollama 内部单次推理的 CPU 计算线程数，与 Worker 并发请求上限（INFERGATE_WORKER_MAX_CONCURRENCY）含义完全不同。
	EnvWorkerOllamaNumThread = "INFERGATE_WORKER_OLLAMA_NUM_THREAD"
	// EnvWorkerGPUGuardEnabled 指定是否启用本地 GPU 显存保护（"true" 或 "false"，默认 "false"）。
	EnvWorkerGPUGuardEnabled = "INFERGATE_WORKER_GPU_GUARD_ENABLED"
	// EnvWorkerGPUUUID 指定启用显存保护时显式绑定的 NVIDIA GPU UUID（启用时必填，严禁回退至默认 GPU 0）。
	EnvWorkerGPUUUID = "INFERGATE_WORKER_GPU_UUID"
	// EnvWorkerGPUReader 指定显存采样后端（"auto"、"nvml" 或 "nvidia-smi"，默认 "auto"）。
	EnvWorkerGPUReader = "INFERGATE_WORKER_GPU_READER"

	// WorkerBackendMock 表示确定性回显 Mock 执行器模式（默认）。
	WorkerBackendMock = "mock"
	// WorkerBackendOllama 表示本地 Ollama HTTP API 执行器模式。
	WorkerBackendOllama = "ollama"

	// WorkerGPUReaderAuto 优先使用 NVML，不可用时自动回退至同 UUID 的 nvidia-smi。
	WorkerGPUReaderAuto = "auto"
	// WorkerGPUReaderNVML 仅使用 NVML。
	WorkerGPUReaderNVML = "nvml"
	// WorkerGPUReaderNvidiaSMI 仅使用 nvidia-smi。
	WorkerGPUReaderNvidiaSMI = "nvidia-smi"

	// DefaultWorkerAdminAddr 是 Worker 管理 HTTP 的默认监听地址。
	DefaultWorkerAdminAddr = ":9091"
	// DefaultWorkerGRPCAddr 是 Worker 内部 gRPC 的默认监听地址。
	DefaultWorkerGRPCAddr = ":50051"
	// DefaultWorkerMaxConcurrency 是单个 Worker 实例的默认并发上限（单位：请求数）。
	DefaultWorkerMaxConcurrency = 4
	// DefaultWorkerMockDelay 是 Mock 执行器的默认模拟推理时延（单位：时长，默认 1s）。
	DefaultWorkerMockDelay = time.Second
	// DefaultWorkerShutdownTimeout 是 Worker 优雅停机的默认共享排空预算（默认 5s）。
	DefaultWorkerShutdownTimeout = 5 * time.Second
	// DefaultWorkerBackend 是 Worker 默认执行器模式（默认路径离线可运行，无需外部 Ollama 或 GPU）。
	DefaultWorkerBackend = WorkerBackendMock
	// DefaultWorkerOllamaBaseURL 是 Ollama 本地服务的默认 HTTP 地址。
	DefaultWorkerOllamaBaseURL = "http://127.0.0.1:11434"
	// DefaultWorkerGPUGuardEnabled 默认关闭显存保护，确保 Mock 与 CPU Ollama 无需 GPU 即可运行。
	DefaultWorkerGPUGuardEnabled = false
	// DefaultWorkerGPUReader 是启用显存保护时的默认采样后端策略。
	DefaultWorkerGPUReader = WorkerGPUReaderAuto
)

// WorkerConfig 保存 Worker 进程的启动配置。
// 零值结构体不合法，必须通过 LoadWorker 加载并校验后使用。
type WorkerConfig struct {
	// AdminAddr 为 Worker 管理 HTTP 服务监听地址（host:port，默认 ":9091"）。
	AdminAddr string
	// GRPCAddr 为 Worker 内部 gRPC 服务监听地址（host:port，默认 ":50051"）。
	GRPCAddr string
	// MaxConcurrency 为单实例本地硬并发执行上限（单位：请求数，默认 4，范围 [1, math.MaxInt32]）。
	// A2 协议 StatusResponse.max_concurrency 为 int32，因此启动期即限制在 int32 正整数范围内，
	// 防止 64 位平台上发生静默截断，且准入组件采用计数器而非按容量预分配切片，避免大值耗尽内存。
	MaxConcurrency int
	// MockDelay 为 Mock 执行器模拟单次推理耗时的时长（默认 1s，必须 >= 0，零值表示立即返回）。
	MockDelay time.Duration
	// WorkerID 为当前 Worker 进程生命周期内固定不变的业务标识（GetStatus.worker_id）。
	// 当前 kind 部署清单通过 Downward API 注入 metadata.name（Pod 名称），不保证跨 Pod 重建唯一；
	// 它与 EndpointSlice 发现及实验对账使用的 Pod UID 属于不同标识，不能按跨重建唯一身份假设。
	WorkerID string
	// ShutdownTimeout 为收到停机信号后排空 HTTP 与 gRPC 在途请求的共享时间上限（默认 5s，必须 > 0）。
	ShutdownTimeout time.Duration
	// Backend 为当前 Worker 实例启用的唯一执行器类型（"mock" 或 "ollama"，默认 "mock"）。
	Backend string
	// OllamaBaseURL 为 Ollama HTTP API 基础地址（默认 "http://127.0.0.1:11434"，规范化去除尾斜杠）。
	OllamaBaseURL string
	// OllamaNumThread 为可选的 Ollama CPU 推理线程数（单位：线程数；0 表示未配置，不向 Ollama 写入 options.num_thread）。
	OllamaNumThread int
	// GPUGuardEnabled 表示是否启用本地 GPU 显存保护（默认 false；仅允许与 ollama 后端组合）。
	GPUGuardEnabled bool
	// GPUUUID 为显式绑定的 NVIDIA GPU UUID（启用显存保护时必填）。
	GPUUUID string
	// GPUReader 为显存采样后端策略（"auto"、"nvml" 或 "nvidia-smi"，默认 "auto"）。
	GPUReader string
	// OTel 保存 Worker 进程级 OpenTelemetry Trace 配置（默认关闭，未启用时不依赖 Jaeger）。
	OTel OTelConfig
	// PProf 保存 Worker 本地 pprof 诊断服务配置（默认关闭，启用时仅允许显式回环 IP）。
	PProf PProfConfig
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

	mockDelayRaw, err := lookupOrDefault(EnvWorkerMockDelay, DefaultWorkerMockDelay.String())
	if err != nil {
		return WorkerConfig{}, err
	}
	mockDelay, err := parseNonNegativeDuration(EnvWorkerMockDelay, mockDelayRaw)
	if err != nil {
		return WorkerConfig{}, err
	}

	workerID, err := loadWorkerID()
	if err != nil {
		return WorkerConfig{}, err
	}

	shutdownTimeoutRaw, err := lookupOrDefault(EnvWorkerShutdownTimeout, DefaultWorkerShutdownTimeout.String())
	if err != nil {
		return WorkerConfig{}, err
	}
	shutdownTimeout, err := parsePositiveDuration(EnvWorkerShutdownTimeout, shutdownTimeoutRaw)
	if err != nil {
		return WorkerConfig{}, err
	}

	backendRaw, err := lookupOrDefault(EnvWorkerBackend, DefaultWorkerBackend)
	if err != nil {
		return WorkerConfig{}, err
	}
	if backendRaw != WorkerBackendMock && backendRaw != WorkerBackendOllama {
		return WorkerConfig{}, fmt.Errorf("%s: must be %q or %q", EnvWorkerBackend, WorkerBackendMock, WorkerBackendOllama)
	}

	ollamaBaseURLRaw, err := lookupOrDefault(EnvWorkerOllamaBaseURL, DefaultWorkerOllamaBaseURL)
	if err != nil {
		return WorkerConfig{}, err
	}
	ollamaBaseURL, err := validateHTTPBaseURL(EnvWorkerOllamaBaseURL, ollamaBaseURLRaw)
	if err != nil {
		return WorkerConfig{}, err
	}

	ollamaNumThread, err := loadOptionalOllamaNumThread()
	if err != nil {
		return WorkerConfig{}, err
	}

	gpuGuardEnabled, gpuUUID, gpuReader, err := loadWorkerGPUGuardConfig(backendRaw)
	if err != nil {
		return WorkerConfig{}, err
	}

	otelCfg, err := loadOTelConfig("infergate-worker")
	if err != nil {
		return WorkerConfig{}, err
	}

	pprofCfg, err := loadPProfConfig(EnvWorkerPProfEnabled, EnvWorkerPProfAddr, DefaultWorkerPProfEnabled, DefaultWorkerPProfAddr)
	if err != nil {
		return WorkerConfig{}, err
	}
	if pprofCfg.Enabled {
		if listenAddrsConflict(pprofCfg.Addr, adminAddr) {
			return WorkerConfig{}, fmt.Errorf("%s must not conflict with %s", EnvWorkerPProfAddr, EnvWorkerAdminAddr)
		}
		if listenAddrsConflict(pprofCfg.Addr, grpcAddr) {
			return WorkerConfig{}, fmt.Errorf("%s must not conflict with %s", EnvWorkerPProfAddr, EnvWorkerGRPCAddr)
		}
	}

	return WorkerConfig{
		AdminAddr:       adminAddr,
		GRPCAddr:        grpcAddr,
		MaxConcurrency:  maxConcurrency,
		MockDelay:       mockDelay,
		WorkerID:        workerID,
		ShutdownTimeout: shutdownTimeout,
		Backend:         backendRaw,
		OllamaBaseURL:   ollamaBaseURL,
		OllamaNumThread: ollamaNumThread,
		GPUGuardEnabled: gpuGuardEnabled,
		GPUUUID:         gpuUUID,
		GPUReader:       gpuReader,
		OTel:            otelCfg,
		PProf:           pprofCfg,
	}, nil
}

// loadWorkerGPUGuardConfig 解析并校验 GPU 显存保护配置。
// 规则：
//   - 默认关闭，Mock 与未启用保护的 CPU Ollama 路径完全不要求 GPU；
//   - 启用保护时禁止与 mock 后端组合（SPEC 第 4 节：Mock 池不读取宿主 GPU），且必须显式提供 GPU UUID；
//   - 显式空值、非法布尔或未知 reader 均拒绝启动。
func loadWorkerGPUGuardConfig(backend string) (enabled bool, uuid string, reader string, err error) {
	enabledRaw, err := lookupOrDefault(EnvWorkerGPUGuardEnabled, strconv.FormatBool(DefaultWorkerGPUGuardEnabled))
	if err != nil {
		return false, "", "", err
	}
	switch enabledRaw {
	case "true":
		enabled = true
	case "false":
		enabled = false
	default:
		return false, "", "", fmt.Errorf("%s: must be \"true\" or \"false\"", EnvWorkerGPUGuardEnabled)
	}

	reader, err = lookupOrDefault(EnvWorkerGPUReader, DefaultWorkerGPUReader)
	if err != nil {
		return false, "", "", err
	}
	if reader != WorkerGPUReaderAuto && reader != WorkerGPUReaderNVML && reader != WorkerGPUReaderNvidiaSMI {
		return false, "", "", fmt.Errorf("%s: must be %q, %q, or %q",
			EnvWorkerGPUReader, WorkerGPUReaderAuto, WorkerGPUReaderNVML, WorkerGPUReaderNvidiaSMI)
	}

	if val, ok := os.LookupEnv(EnvWorkerGPUUUID); ok {
		if err := validateModelName(EnvWorkerGPUUUID, val); err != nil {
			return false, "", "", err
		}
		if strings.ContainsAny(val, " \t\r\n") {
			return false, "", "", fmt.Errorf("%s: must not contain whitespace", EnvWorkerGPUUUID)
		}
		uuid = val
	}

	if enabled {
		if backend == WorkerBackendMock {
			return false, "", "", fmt.Errorf("%s cannot be enabled when %s is %q", EnvWorkerGPUGuardEnabled, EnvWorkerBackend, WorkerBackendMock)
		}
		if uuid == "" {
			return false, "", "", fmt.Errorf("%s: is required when %s is true", EnvWorkerGPUUUID, EnvWorkerGPUGuardEnabled)
		}
	}

	return enabled, uuid, reader, nil
}

// loadOptionalOllamaNumThread 解析可选的 INFERGATE_WORKER_OLLAMA_NUM_THREAD。
// 未设置时返回 0（表示保持 Ollama 默认行为，不向 options 写入 num_thread）；
// 显式设置时必须是 [1, math.MaxInt32] 内的十进制正整数，拒绝空串、0、负数、非整数与溢出。
func loadOptionalOllamaNumThread() (int, error) {
	raw, ok := os.LookupEnv(EnvWorkerOllamaNumThread)
	if !ok {
		return 0, nil
	}
	if raw == "" {
		return 0, fmt.Errorf("%s: must not be empty", EnvWorkerOllamaNumThread)
	}
	v, err := parsePositiveInt(EnvWorkerOllamaNumThread, raw)
	if err != nil {
		return 0, err
	}
	if v > math.MaxInt32 {
		return 0, fmt.Errorf("%s: must not exceed %d", EnvWorkerOllamaNumThread, math.MaxInt32)
	}
	return v, nil
}

// loadWorkerID 解析可选的 INFERGATE_WORKER_ID；未设置时在启动期生成一次带主机名、PID 与随机后缀的
// 本地唯一标识，确保同机多实例不冲突且整个进程生命周期内 GetStatus 返回值稳定不变。
func loadWorkerID() (string, error) {
	val, ok := os.LookupEnv(EnvWorkerID)
	if !ok {
		return defaultWorkerID(), nil
	}
	if val == "" || strings.TrimSpace(val) != val {
		return "", fmt.Errorf("%s: must not be empty or contain leading/trailing whitespace", EnvWorkerID)
	}
	return val, nil
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "local"
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return fmt.Sprintf("worker-%s-%d", host, os.Getpid())
	}
	return fmt.Sprintf("worker-%s-%d-%s", host, os.Getpid(), hex.EncodeToString(suffix[:]))
}
