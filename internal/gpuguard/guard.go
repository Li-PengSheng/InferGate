// Package gpuguard 实现 Worker 本地 GPU 显存采样、双阈值迟滞保护与新鲜度判定。
//
// 边界说明：
//   - 本包仅负责 GPU 显存读数、双阈值状态机（>=90% 暂停、<=85% 恢复、>5s 过期）与后台周期采样；
//   - 不持有 Worker 并发名额计数，不在锁内执行 NVML 或外部进程调用，也不中断已在途的推理请求；
//   - Mock 模式与未启用保护的 CPU Ollama 路径完全不初始化本包，无 NVIDIA 驱动亦可正常构建运行。
package gpuguard

import (
	"errors"
	"fmt"
	"math/bits"
	"sync"
	"time"
)

// GPU 显存保护与采样的具名默认常量（与 docs/SPEC.md 第 4 节一致）。
const (
	// HighWatermarkPercent 为触发暂停新派发的显存占比高水位（used / total >= 90%）。
	HighWatermarkPercent uint64 = 90
	// LowWatermarkPercent 为允许恢复接流的显存占比低水位（used / total <= 85%）。
	LowWatermarkPercent uint64 = 85
	// DefaultSampleInterval 为后台显存采样器的默认采样周期（1 秒）。
	DefaultSampleInterval = time.Second
	// DefaultStaleThreshold 为显存样本的有效新鲜度上限（超过 5 秒视为 STALE）。
	DefaultStaleThreshold = 5 * time.Second
)

// ErrInvalidSample 表示采集到的 GPU 显存样本违反 total > 0 或 used <= total 不变量。
var ErrInvalidSample = errors.New("invalid gpu memory sample")

// State 表示 GPU 显存保护的当前对外状态（与 inference.v1.GpuGuardState 对齐）。
type State int

const (
	// StateDisabled 表示未启用 GPU 显存保护（Mock 或未开启保护的 Ollama）。
	StateDisabled State = iota
	// StateOK 表示显存样本新鲜且未触发暂停阈值，允许接收新请求。
	StateOK
	// StatePaused 表示显存占比触发高水位（>=90%）且尚未回落至 <=85%，暂停新派发。
	StatePaused
	// StateStale 表示尚未取得首个有效样本，或最近一次有效样本已超过 5 秒，视为不可用并暂停新派发。
	StateStale
)

func (s State) String() string {
	switch s {
	case StateDisabled:
		return "disabled"
	case StateOK:
		return "ok"
	case StatePaused:
		return "paused"
	case StateStale:
		return "stale"
	default:
		return fmt.Sprintf("unknown(%d)", int(s))
	}
}

// Sample 表示单次成功的 GPU 显存读数（单位：字节）。
type Sample struct {
	UsedBytes  uint64
	TotalBytes uint64
}

// Validate 校验单次显存样本满足 total > 0 且 used <= total，防止除零或非法读数污染保护状态。
func (s Sample) Validate() error {
	if s.TotalBytes == 0 {
		return fmt.Errorf("%w: total bytes must be positive", ErrInvalidSample)
	}
	if s.UsedBytes > s.TotalBytes {
		return fmt.Errorf("%w: used bytes (%d) exceeds total bytes (%d)", ErrInvalidSample, s.UsedBytes, s.TotalBytes)
	}
	return nil
}

// Snapshot 表示某一时刻 GPU 显存保护的一致性只读快照。
type Snapshot struct {
	Enabled    bool
	State      State
	HasSample  bool
	UsedBytes  uint64
	TotalBytes uint64
	SampledAt  time.Time
}

// Accepting 返回当前 GPU 保护快照是否允许接收新请求（禁用或 StateOK 时为 true）。
func (s Snapshot) Accepting() bool {
	return !s.Enabled || s.State == StateOK
}

// DisabledSnapshot 返回未启用 GPU 显存保护时的固定快照（optional 显存与采样时间均保持缺失）。
func DisabledSnapshot() Snapshot {
	return Snapshot{
		Enabled: false,
		State:   StateDisabled,
	}
}

// GuardOption 配置 Guard 的可选参数（主要用于测试注入可控时钟与阈值）。
type GuardOption func(*Guard)

// WithClock 注入可控时钟（默认 time.Now），用于确定性验证 5 秒过期与恢复边界。
func WithClock(now func() time.Time) GuardOption {
	return func(g *Guard) {
		if now != nil {
			g.now = now
		}
	}
}

// WithStaleThreshold 覆盖样本过期阈值（默认 5s，仅接收正时长）。
func WithStaleThreshold(d time.Duration) GuardOption {
	return func(g *Guard) {
		if d > 0 {
			g.staleThreshold = d
		}
	}
}

// Guard 使用互斥锁维护已启用 GPU 显存保护的内存状态机。
//
// 迟滞与过期正交设计：
//   - paused 单独记录“显存高水位暂停记忆”（>=90% 置 true，<=85% 置 false，中间区间保持不变）；
//   - 首次有效样本若直接落在 (85%, 90%) 区间，因尚未触发过 >=90% 高水位，paused 保持初始 false（StateOK）；
//   - STALE 仅在读取 Snapshot 时按 now.Sub(lastSampledAt) > staleThreshold 动态判定，绝不覆盖 paused。
//     因此当出现 91%（PAUSED）-> 超过 5 秒（STALE）-> 新样本 88% 时，过期解除后仍保持 PAUSED，
//     直到显存真正回落至 <=85% 才恢复接流，防止短暂采样中断绕过迟滞保护。
//   - 采样失败或非法样本绝不刷新 lastSampledAt，也不改写 paused。
type Guard struct {
	mu             sync.Mutex
	now            func() time.Time
	staleThreshold time.Duration

	hasSample     bool
	lastUsed      uint64
	lastTotal     uint64
	lastSampledAt time.Time
	paused        bool
}

// NewGuard 创建已启用状态的 GPU 显存保护状态机。
// 初始尚未取得首个有效样本，Snapshot() 返回 StateStale 拒绝新请求，直到首个有效样本到达。
func NewGuard(opts ...GuardOption) *Guard {
	g := &Guard{
		now:            time.Now,
		staleThreshold: DefaultStaleThreshold,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(g)
		}
	}
	return g
}

// RecordSample 校验并记录一次新的显存样本，刷新最近有效采样时间并按双阈值更新 paused 状态。
// 若样本非法（total == 0 或 used > total），返回 ErrInvalidSample 且不修改任何内部状态。
//
// 时钟约定：在持锁后调用 g.now()（须为纯内存、快速、不可重入时钟）并保留原始 time.Time，
// 避免锁前旧时间戳错序，同时保留 Go time.Now() 的单调时钟读数以供后续 Sub() 免疫墙钟跳变。
func (g *Guard) RecordSample(sample Sample) error {
	if err := sample.Validate(); err != nil {
		return err
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	g.hasSample = true
	g.lastUsed = sample.UsedBytes
	g.lastTotal = sample.TotalBytes
	g.lastSampledAt = g.now()

	switch {
	case ratioAtLeastPercent(sample.UsedBytes, sample.TotalBytes, HighWatermarkPercent):
		g.paused = true
	case ratioAtMostPercent(sample.UsedBytes, sample.TotalBytes, LowWatermarkPercent):
		g.paused = false
		// 85% < ratio < 90% 时保持原有 g.paused，实现高低水位迟滞。
	}
	return nil
}

// RecordError 记录一次采样失败事件。
// 按 SPEC 约定，采样失败绝不刷新最近有效样本时间，也不覆盖已有 paused 状态。
func (g *Guard) RecordError(_ error) {
	// 故意不刷新 lastSampledAt 或 paused；保留该方法使采样器失败路径语义显式可读。
}

// Snapshot 在短内存锁内读取最新时间并返回当前一致的 GPU 保护快照（纯内存运算，绝不执行硬件 I/O）。
// 内部新鲜度计算保留单调时钟差，对外暴露的 SampledAt 统一转换为 UTC 时间戳。
func (g *Guard) Snapshot() Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.now()
	snap := Snapshot{
		Enabled:    true,
		HasSample:  g.hasSample,
		UsedBytes:  g.lastUsed,
		TotalBytes: g.lastTotal,
	}
	if g.hasSample {
		snap.SampledAt = g.lastSampledAt.UTC()
	}

	if !g.hasSample || now.Sub(g.lastSampledAt) > g.staleThreshold {
		snap.State = StateStale
		return snap
	}
	if g.paused {
		snap.State = StatePaused
		return snap
	}
	snap.State = StateOK
	return snap
}

// ratioAtLeastPercent 使用 128 位精确整数乘法比较 used*100 >= total*percent，
// 避免浮点精度误差以及大 uint64 乘法溢出。调用方须保证 total > 0。
func ratioAtLeastPercent(used, total, percent uint64) bool {
	uHi, uLo := bits.Mul64(used, 100)
	tHi, tLo := bits.Mul64(total, percent)
	if uHi != tHi {
		return uHi > tHi
	}
	return uLo >= tLo
}

// ratioAtMostPercent 使用 128 位精确整数乘法比较 used*100 <= total*percent。
func ratioAtMostPercent(used, total, percent uint64) bool {
	uHi, uLo := bits.Mul64(used, 100)
	tHi, tLo := bits.Mul64(total, percent)
	if uHi != tHi {
		return uHi < tHi
	}
	return uLo <= tLo
}
