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
//   - ReadMemory 不在任何 Guard/Admission 锁内调用；实现应尽量响应 ctx 取消/超时（nvidia-smi 由
//     exec.CommandContext + 进程组强杀；NVML C 调用为同步阻塞，依赖采样协程独占关闭与外层有界 Wait）。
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
// Reader 生命周期与停机边界（单所有者模型）：
//   - 未调用 Start 时：由调用方通过 Close() 释放 Reader（覆盖端口绑定失败等启动错误路径）。
//   - 一旦 Start(ctx) 成功：Reader 生命周期完全移交给唯一采样协程独占；
//     采样循环退出后，由该协程串行调用 reader.Close()，关闭完成后才关闭 doneCh。
//     因此绝不会在 NVML ReadMemory 仍执行时并发 dlclose，也不派生额外协程。
//   - 停机时调用方仅取消 ctx 并在有限预算内 Wait(waitCtx)；若 ReadMemory 或 reader.Close()
//     因底层驱动卡死导致 Wait 超时，调用方应直接返回错误退出进程，此后调用 Close() 也不会再次同步阻塞。
type Sampler struct {
	guard    *Guard
	reader   Reader
	interval time.Duration
	logger   *slog.Logger

	mu      sync.Mutex
	started bool
	closed  bool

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

// Start 启动唯一后台采样 goroutine，并将 Reader 的关闭所有权移交给该协程。
// 若采样器已启动或已在未启动状态下关闭，则直接返回。
func (s *Sampler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.started || s.closed {
		s.mu.Unlock()
		return
	}
	s.started = true
	s.mu.Unlock()

	// 唯一采样 goroutine：由调用方取消 ctx 驱动退出，串行关闭 Reader 后关闭 s.doneCh。
	go s.run(ctx)
}

func (s *Sampler) run(ctx context.Context) {
	defer func() {
		// 在采样协程内串行关闭 Reader，保证与 ReadMemory 永不并发，
		// 且在 Reader 关闭完成后才关闭 doneCh，使 Wait() 返回即代表全部资源回收完成。
		if err := s.closeReaderOnce(); err != nil {
			s.logger.Warn("close gpu reader failed", "err", err)
		}
		close(s.doneCh)
	}()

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

// Wait 有界等待后台采样 goroutine 退出并完成 Reader 关闭。
// 若 ReadMemory 或 Reader.Close 阻塞超出 ctx 预算，立即返回 ctx.Err()，绝不无限等待。
func (s *Sampler) Wait(ctx context.Context) error {
	select {
	case <-s.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 仅在采样器尚未启动时同步关闭 Reader（覆盖启动失败路径）。
// 一旦 Start 已调用，Reader 关闭由采样协程独占完成，此处绝不再同步调用 reader.Close()，
// 避免在 Wait 超时后因底层驱动持锁阻塞而破坏 Worker 的有界停机。
func (s *Sampler) Close() error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		select {
		case <-s.doneCh:
			return s.closeErr
		default:
			return nil
		}
	}
	if s.closed {
		s.mu.Unlock()
		return s.closeErr
	}
	s.closed = true
	s.mu.Unlock()

	return s.closeReaderOnce()
}

func (s *Sampler) closeReaderOnce() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.reader.Close()
	})
	return s.closeErr
}
