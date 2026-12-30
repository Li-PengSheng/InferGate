package gpuguard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultSMITimeout 为单次 nvidia-smi 外部命令调用的有界超时上限。
	DefaultSMITimeout = 2 * time.Second
	defaultSMIBinary  = "nvidia-smi"
	bytesPerMiB       = uint64(1024 * 1024)
	maxMiBWithoutOvf  = math.MaxUint64 / bytesPerMiB
)

// SMIOption 配置 nvidia-smi 采样器（支持单测注入受控可执行文件与短超时）。
type SMIOption func(*SMIReader)

// WithSMIBinary 指定 nvidia-smi 可执行路径（默认通过 PATH 查找 "nvidia-smi"）。
func WithSMIBinary(path string) SMIOption {
	return func(r *SMIReader) {
		if strings.TrimSpace(path) != "" {
			r.binary = path
		}
	}
}

// WithSMITimeout 覆盖单次 nvidia-smi 调用超时（默认 2s）。
func WithSMITimeout(d time.Duration) SMIOption {
	return func(r *SMIReader) {
		if d > 0 {
			r.timeout = d
		}
	}
}

// SMIReader 通过 exec.CommandContext 直接调用 nvidia-smi 读取指定 GPU UUID 的显存使用量。
// 绝不使用 shell 拼接命令，并对输出中的 UUID、数值范围与 MiB->bytes 乘法溢出做严格校验。
type SMIReader struct {
	uuid    string
	binary  string
	timeout time.Duration
}

// NewSMIReader 创建绑定到固定 GPU UUID 的 nvidia-smi 采样器。
func NewSMIReader(uuid string, opts ...SMIOption) (*SMIReader, error) {
	if strings.TrimSpace(uuid) == "" {
		return nil, errors.New("gpuguard: gpu uuid must not be empty")
	}
	r := &SMIReader{
		uuid:    uuid,
		binary:  defaultSMIBinary,
		timeout: DefaultSMITimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r, nil
}

// ReadMemory 在有界超时上下文下执行 nvidia-smi 查询并校验返回行严格匹配绑定的 GPU UUID。
func (r *SMIReader) ReadMemory(ctx context.Context) (Sample, error) {
	if err := ctx.Err(); err != nil {
		return Sample{}, err
	}

	sampleCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	// 直接以参数数组调用可执行文件，禁止 sh -c 字符串拼接，避免命令注入。
	cmd := exec.CommandContext(
		sampleCtx,
		r.binary,
		"--id="+r.uuid,
		"--query-gpu=uuid,memory.used,memory.total",
		"--format=csv,noheader,nounits",
	)
	configureSMICommandProcessGroup(cmd)
	// WaitDelay 兜底防止孤儿孙进程残留管道描述符使 cmd.Wait 超出超时预算。
	cmd.WaitDelay = 200 * time.Millisecond
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		if sampleCtx.Err() != nil {
			return Sample{}, fmt.Errorf("nvidia-smi sample canceled or timed out: %w", sampleCtx.Err())
		}
		return Sample{}, fmt.Errorf("nvidia-smi execution failed: %w", err)
	}

	return parseNvidiaSMIOutput(r.uuid, stdout.Bytes())
}

// Close 实现 io.Closer；SMIReader 无长驻句柄，关闭为幂等空操作。
func (r *SMIReader) Close() error {
	return nil
}

// parseNvidiaSMIOutput 严格解析单行 "uuid, memory.used(MiB), memory.total(MiB)" 输出。
// 必须恰好返回 1 行且首列 UUID 与绑定值完全一致，防止静默误读其他 GPU。
func parseNvidiaSMIOutput(expectedUUID string, raw []byte) (Sample, error) {
	var lines []string
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			lines = append(lines, trimmed)
		}
	}
	if len(lines) != 1 {
		return Sample{}, fmt.Errorf("%w: nvidia-smi expected 1 output line, got %d", ErrInvalidSample, len(lines))
	}

	fields := strings.Split(lines[0], ",")
	if len(fields) != 3 {
		return Sample{}, fmt.Errorf("%w: nvidia-smi expected 3 csv columns, got %d", ErrInvalidSample, len(fields))
	}

	gotUUID := strings.TrimSpace(fields[0])
	if gotUUID != expectedUUID {
		return Sample{}, fmt.Errorf("%w: nvidia-smi returned uuid %q, want %q", ErrInvalidSample, gotUUID, expectedUUID)
	}

	usedMiB, err := strconv.ParseUint(strings.TrimSpace(fields[1]), 10, 64)
	if err != nil {
		return Sample{}, fmt.Errorf("%w: invalid memory.used value: %w", ErrInvalidSample, err)
	}
	totalMiB, err := strconv.ParseUint(strings.TrimSpace(fields[2]), 10, 64)
	if err != nil {
		return Sample{}, fmt.Errorf("%w: invalid memory.total value: %w", ErrInvalidSample, err)
	}
	if totalMiB > maxMiBWithoutOvf || usedMiB > maxMiBWithoutOvf {
		return Sample{}, fmt.Errorf("%w: memory MiB value overflows uint64 bytes", ErrInvalidSample)
	}

	sample := Sample{
		UsedBytes:  usedMiB * bytesPerMiB,
		TotalBytes: totalMiB * bytesPerMiB,
	}
	if err := sample.Validate(); err != nil {
		return Sample{}, err
	}
	return sample, nil
}
