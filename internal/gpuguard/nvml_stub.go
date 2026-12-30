//go:build !linux || !cgo

package gpuguard

import "fmt"

// NewNVMLReader 在非 Linux 或禁用 CGO 环境下返回 ErrNVMLUnavailable，
// 保证默认 CPU/Mock 路径与跨平台构建均不依赖 NVIDIA 驱动库。
func NewNVMLReader(_ string) (Reader, error) {
	return nil, fmt.Errorf("%w: nvml dynamic loading requires linux with cgo enabled", ErrNVMLUnavailable)
}
