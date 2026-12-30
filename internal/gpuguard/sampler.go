package gpuguard

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"
)

// Reader 抽象单块已绑定 GPU UUID 的显存采样后端（Fake、NVML 或 nvidia-smi）。
//
// 契约约束：
//   - ReadMemory 不在任何锁内调用；实现应尽量响应 ctx 取消/超时（nvidia-smi 由 exec.CommandContext
//     强杀子进程；NVML C 调用为同步阻塞，依赖健康驱动快速返回，停机时由外层施加有界等待）。
//   - Close 负责释放底层句柄（如 nvmlShutdown / dlclose），应幂等安全。
type Reader interface {
	ReadMemory(ctx context.Context) (Sample, error)
	io.Closer
}

// SamplerOption 配置周期采样器参数。
type SamplerOption func(*Sampler)

// WithSampleInterval 设置采样周期（默认 1s，必须 > 0）。
func WithSampleInterval(d time.Duration) SamplerOption {
	return func(s *Sampler) {
		if d > 0 {
			s.interval = d
		}
	}
}

// WithSamplerLogger 注入结构化日志器（默认静默丢弃）。
func WithSamplerLogger(logger *slog.Logger) SamplerOption {
	return func(s *Sampler) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// Sampler 维护唯一一个后台采样 goroutine，按周期读取显存并写入 Guard。
//
// Goroutine 与资源生命周期：
//   - Start(ctx) 至多启动 1 个采样 goroutine（sync.Once 保护），禁止每次采样派生新协程；
//   - 采样循环在启动时立即尝试获取首个样本，随后每 interval 采样一次，所有 Reader I/O
//     均在 Guard 锁外执行，仅在写入样本时短时持有 Guard.mu；
//   - 当 Start 传入的 ctx 被取消时，采样循环退出并关闭 doneCh；
//   - 调用方在 Worker 停机时通过 cancel() + Wait(stopCtx) 等待采样协程退出，再调用 Close() 释放 Reader。
type Sampler struct {
	guard    *Guard
	reader   Reader
	interval time.Duration
	logger   *slog.Logger

	startOnce sync.Once
	doneCh    chan struct{}
	closeOnce sync.Once
	closeErr  error
}

// NewSampler 构造绑定到指定 Guard 与 Reader 的周期采样器。
func NewSampler(guard *Guard, reader Reader, opts ...SamplerOption) (*Sampler, error) {
	if guard == nil {
		return nil, errors.New("gpuguard: guard must not be nil")
	}
	if reader == nil {
		return nil, errors.New("gpuguard: reader must not be nil")
	}

	s := &Sampler{
		guard:    guard,
		reader:   reader,
		interval: DefaultSampleInterval,
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		doneCh:   make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// Start 启动唯一后台采样 goroutine。ctx 取消时退出并关闭 doneCh。
func (s *Sampler) Start(ctx context.Context) {
	s.startOnce.Do(func() {
		// 唯一采样 goroutine：由调用方取消 ctx 驱动退出，退出后关闭 s.doneCh，
		// 调用方通过 s.Wait(stopCtx) 有界等待其结束。
		go s.run(ctx)
	})
}

func (s *Sampler) run(ctx context.Context) {
	defer close(s.doneCh)

	// 启动时尽快采集首个样本，避免冷启动白等 1 秒停留在 STALE。
	s.sampleOnce(ctx)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sampleOnce(ctx)
		}
	}
}

func (s *Sampler) sampleOnce(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	sample, err := s.reader.ReadMemory(ctx)
	if err != nil {
		s.guard.RecordError(err)
		if ctx.Err() == nil {
			s.logger.Warn("gpu memory sample failed", "err", err)
		}
		return
	}
	if err := s.guard.RecordSample(sample); err != nil {
		s.guard.RecordError(err)
		s.logger.Warn("gpu memory sample rejected", "err", err)
	}
}

// Wait 有界等待后台采样 goroutine 退出；若未曾调用 Start，请勿调用 Wait。
func (s *Sampler) Wait(ctx context.Context) error {
	select {
	case <-s.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 幂等地关闭底层 Reader（应在采样协程已退出或强停兜底后调用）。
func (s *Sampler) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.reader.Close()
	})
	return s.closeErr
}
