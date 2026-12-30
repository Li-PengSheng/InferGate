package gpuguard

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
)

// 支持的 GPU 显存采样器模式（与 INFERGATE_WORKER_GPU_READER 配置值一致）。
const (
	// ReaderModeAuto 优先使用 NVML，初始化或采样失败时自动回退至同 UUID 的 nvidia-smi。
	ReaderModeAuto = "auto"
	// ReaderModeNVML 仅使用 NVML 采样，不自动回退。
	ReaderModeNVML = "nvml"
	// ReaderModeNvidiaSMI 仅使用 nvidia-smi 子进程采样。
	ReaderModeNvidiaSMI = "nvidia-smi"
)

// ErrNVMLUnavailable 表示当前环境缺少 libnvidia-ml.so.1 或 NVML 初始化失败。
var ErrNVMLUnavailable = errors.New("nvml unavailable")

// ReaderFactory 按显式 GPU UUID 创建对应采样器实例。
type ReaderFactory func(uuid string) (Reader, error)

// NewReader 按配置模式与显式 GPU UUID 创建生产采样器。
// 任何模式均严格绑定到同一 GPU UUID，禁止静默回退至其他 GPU 或默认 GPU 0。
func NewReader(mode, uuid string, logger *slog.Logger) (Reader, error) {
	if strings.TrimSpace(uuid) == "" {
		return nil, errors.New("gpuguard: gpu uuid must not be empty")
	}
	smiFactory := func(id string) (Reader, error) {
		return NewSMIReader(id)
	}
	switch mode {
	case "", ReaderModeAuto:
		return NewAutoReader(uuid, NewNVMLReader, smiFactory, logger)
	case ReaderModeNVML:
		return NewNVMLReader(uuid)
	case ReaderModeNvidiaSMI:
		return smiFactory(uuid)
	default:
		return nil, fmt.Errorf("gpuguard: unsupported reader mode %q", mode)
	}
}

// NewAutoReader 创建“NVML 优先、失败回退同 UUID nvidia-smi”的组合采样器。
// 若 NVML 初始化即失败，则直接回退创建 nvidia-smi；若 NVML 初始化成功但运行期采样失败，
// 则按需延迟初始化并尝试同 UUID 的 nvidia-smi，确保两路径始终读取同一块物理 GPU。
func NewAutoReader(uuid string, nvmlFactory, smiFactory ReaderFactory, logger *slog.Logger) (Reader, error) {
	if strings.TrimSpace(uuid) == "" {
		return nil, errors.New("gpuguard: gpu uuid must not be empty")
	}
	if nvmlFactory == nil || smiFactory == nil {
		return nil, errors.New("gpuguard: nvmlFactory and smiFactory must not be nil")
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	nvmlReader, err := nvmlFactory(uuid)
	if err != nil {
		logger.Warn("nvml reader unavailable, falling back to nvidia-smi for bound gpu uuid",
			"gpu_uuid", uuid,
			"err", err,
		)
		return smiFactory(uuid)
	}

	return &autoFallbackReader{
		uuid:       uuid,
		primary:    nvmlReader,
		smiFactory: smiFactory,
		logger:     logger,
	}, nil
}

type autoFallbackReader struct {
	uuid       string
	primary    Reader
	smiFactory ReaderFactory
	logger     *slog.Logger

	mu       sync.Mutex
	fallback Reader
	closed   bool
}

func (r *autoFallbackReader) ReadMemory(ctx context.Context) (Sample, error) {
	if err := ctx.Err(); err != nil {
		return Sample{}, err
	}
	sample, primaryErr := r.primary.ReadMemory(ctx)
	if primaryErr == nil {
		return sample, nil
	}

	fb, fbInitErr := r.getOrInitFallback()
	if fbInitErr != nil {
		return Sample{}, fmt.Errorf("nvml read failed (%w); nvidia-smi fallback init failed (%w)", primaryErr, fbInitErr)
	}

	fbSample, fbErr := fb.ReadMemory(ctx)
	if fbErr != nil {
		return Sample{}, fmt.Errorf("nvml read failed (%w); nvidia-smi fallback read failed (%w)", primaryErr, fbErr)
	}
	return fbSample, nil
}

func (r *autoFallbackReader) getOrInitFallback() (Reader, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("gpuguard: reader is closed")
	}
	if r.fallback != nil {
		return r.fallback, nil
	}
	fb, err := r.smiFactory(r.uuid)
	if err != nil {
		return nil, err
	}
	r.logger.Warn("nvml runtime sample failed, activated nvidia-smi fallback", "gpu_uuid", r.uuid)
	r.fallback = fb
	return fb, nil
}

func (r *autoFallbackReader) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	primary := r.primary
	fallback := r.fallback
	r.mu.Unlock()

	var errs []error
	if primary != nil {
		if err := primary.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if fallback != nil {
		if err := fallback.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
