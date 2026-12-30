//go:build linux && cgo

package gpuguard

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/NVIDIA/go-nvml/pkg/nvml"
)

// nvmlReader 基于 NVIDIA 官方 Go NVML 绑定读取指定 GPU UUID 的显存使用量。
//
// 生命周期与停机边界：
//   - 启动时初始化一次 NVML 并按 UUID 绑定唯一设备句柄，周期调用 GetMemoryInfo，
//     最终在采样协程退出（或未启动失败路径）时统一调用一次 nvml.Shutdown；禁止每轮重复 Init/Shutdown；
//   - 底层 GetMemoryInfo / Shutdown 仍为同步 C 调用，不接受 context 取消；
//     通过 Sampler 单所有者模型保证 ReadMemory 与 Close 永不并发，停机时由上层 Wait 施加有界预算。
type nvmlReader struct {
	mu     sync.Mutex
	device nvml.Device
	closed bool
}

// NewNVMLReader 初始化 NVML 并显式绑定到目标 GPU UUID（禁止静默回退到 GPU 0）。
// 在无 NVIDIA 驱动、缺少 libnvidia-ml.so.1 或找不到目标 UUID 时返回包含 ErrNVMLUnavailable 的错误。
func NewNVMLReader(uuid string) (Reader, error) {
	if strings.TrimSpace(uuid) == "" {
		return nil, fmt.Errorf("%w: gpu uuid must not be empty", ErrNVMLUnavailable)
	}

	if ret := nvml.Init(); ret != nvml.SUCCESS {
		return nil, fmt.Errorf("%w: nvml.Init failed: %s", ErrNVMLUnavailable, nvml.ErrorString(ret))
	}

	dev, ret := nvml.DeviceGetHandleByUUID(uuid)
	if ret != nvml.SUCCESS {
		_ = nvml.Shutdown()
		return nil, fmt.Errorf("%w: nvml.DeviceGetHandleByUUID failed: %s", ErrNVMLUnavailable, nvml.ErrorString(ret))
	}

	return &nvmlReader{device: dev}, nil
}

func (r *nvmlReader) ReadMemory(ctx context.Context) (Sample, error) {
	if err := ctx.Err(); err != nil {
		return Sample{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return Sample{}, errors.New("nvml reader is closed")
	}

	mem, ret := r.device.GetMemoryInfo()
	if ret != nvml.SUCCESS {
		return Sample{}, fmt.Errorf("nvml.Device.GetMemoryInfo failed: %s", nvml.ErrorString(ret))
	}

	sample := Sample{
		UsedBytes:  mem.Used,
		TotalBytes: mem.Total,
	}
	if err := sample.Validate(); err != nil {
		return Sample{}, err
	}
	return sample, nil
}

func (r *nvmlReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true

	if ret := nvml.Shutdown(); ret != nvml.SUCCESS {
		return fmt.Errorf("nvml.Shutdown failed: %s", nvml.ErrorString(ret))
	}
	return nil
}
