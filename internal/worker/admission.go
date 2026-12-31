// Package worker 实现 InferGate Worker 进程的本地非阻塞并发准入控制与执行器抽象。
//
// 边界说明：
//   - 仅 Gateway 维护等待队列；Worker 只做即时准入或拒绝，绝不设立第二层等待队列，
//     避免双层排队导致延迟不可控、背压失真以及取消传播复杂化。
//   - 本包仅负责本地并发名额与排空状态管理，不涉及网络监听、gRPC 编码或 Gateway 路由。
package worker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/Li-PengSheng/InferGate/internal/gpuguard"
)

// 准入拒绝的结构化错误，供 gRPC 层精确映射为对应的标准 gRPC Status 与 ErrorInfo。
var (
	// ErrCapacityFull 表示 Worker 瞬时在途执行数已达本地硬上限（不代表节点不健康）。
	ErrCapacityFull = errors.New("worker capacity full")
	// ErrDraining 表示 Worker 已进入停机排空或停止接收新请求状态。
	ErrDraining = errors.New("worker is draining")
	// ErrGPUGuard 表示显存占比触发高水位保护（>=90% 且尚未回落至 <=85%），暂停新请求。
	ErrGPUGuard = errors.New("worker paused by gpu memory guard")
	// ErrGPUStale 表示已启用显存保护但尚无首个有效样本或样本超过 5 秒过期，拒绝新请求。
	ErrGPUStale = errors.New("worker gpu memory telemetry stale")
)

// Snapshot 表示某一时刻 Worker 准入状态的一致性只读快照。
type Snapshot struct {
	// MaxConcurrency 为单实例本地硬并发上限（单位：请求数）。
	MaxConcurrency int32
	// ActiveRequests 为当前正在执行的请求数（单位：请求数），始终满足 0 <= ActiveRequests <= MaxConcurrency。
	ActiveRequests int32
	// AcceptingRequests 表示是否允许接收新请求（排空、GPU 暂停或样本过期时为 false；瞬时满载时仍为 true）。
	AcceptingRequests bool
	// Draining 表示是否已进入停机排空状态。
	Draining bool
	// GPU 为同一临界区读取的 GPU 显存保护状态快照（未启用保护时为 DisabledSnapshot）。
	GPU gpuguard.Snapshot
}

// AdmissionOption 配置本地并发准入控制器的可选依赖。
type AdmissionOption func(*Admission)

// WithGPUGuard 将已启用的 GPU 显存保护状态机接入本地准入控制器。
// 锁顺序约定：Admission 始终以 a.mu -> gpuGuard.mu 的单向顺序读取纯内存快照，
// gpuGuard 绝不反向调用 Admission，且采样器 I/O 均在任何锁外完成，无死锁风险。
func WithGPUGuard(guard *gpuguard.Guard) AdmissionOption {
	return func(a *Admission) {
		a.gpuGuard = guard
	}
}

// Admission 使用互斥锁与整型计数器维护 Worker 的本地非阻塞并发硬上限。
//
// 为什么采用 sync.Mutex + Counter 而非带缓冲 channel 或先读后加：
//   - 准入判断需要同时检查 draining/accepting 与 active < maxConcurrency，并在同一临界区内
//     完成 active++。若先读取 active 再独立递增，多协程并发进入时会产生 TOCTOU 竞态导致超发；
//   - 使用整型计数器仅占 O(1) 内存，即使配置大至 math.MaxInt32 也不会预分配等比例内存；
//   - 锁内仅做内存状态读写，严禁在持锁期间执行 Mock、网络 I/O 或 RPC 调用。
//
// 状态组合语义（accepting_requests 由 !draining 与 GPU Guard 状态共同决定）：
//   - draining=false, accepting=true  ：正常运行，可接收新请求；普通并发满载时仍维持该组合。
//   - draining=false, accepting=false ：未停机但 GPU Guard 处于 PAUSED 或 STALE 等资源保护状态，拒绝新请求。
//   - draining=true,  accepting=false ：已进入停机排空，不可逆地停止接收新请求，等待在途归零；
//     即使后续 GPU 样本恢复也不得重新变为 accepting=true。
//   - draining=true,  accepting=true  ：非法组合，任何状态变更方法均不得产生此状态。
type Admission struct {
	mu             sync.Mutex
	maxConcurrency int32
	active         int32
	draining       bool
	gpuGuard       *gpuguard.Guard
	// drainedCh 在进入排空且 active 降为 0 时由持锁路径唯一关闭，供停机流程等待在途任务退出。
	drainedCh     chan struct{}
	drainedClosed bool
}

// NewAdmission 创建本地并发准入控制器，要求 maxConcurrency 位于 [1, math.MaxInt32]。
func NewAdmission(maxConcurrency int, opts ...AdmissionOption) (*Admission, error) {
	if maxConcurrency <= 0 || maxConcurrency > math.MaxInt32 {
		return nil, fmt.Errorf("maxConcurrency must be in [1, %d], got %d", math.MaxInt32, maxConcurrency)
	}
	a := &Admission{
		maxConcurrency: int32(maxConcurrency),
		drainedCh:      make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a, nil
}

// Acquire 尝试非阻塞获取一个执行名额。
//
// 同一临界区内严格按以下优先级校验并递增唯一 active 计数：
//  1. Worker 已进入 draining -> 返回 ErrDraining（不可逆，GPU 恢复不能逆转排空）；
//  2. 已启用 GPU 保护且状态为 PAUSED / STALE -> 分别返回 ErrGPUGuard / ErrGPUStale；
//  3. active >= maxConcurrency -> 返回 ErrCapacityFull（不改变 accepting 状态）；
//  4. 全部通过 -> 递增 active 并返回 sync.Once 保护的唯一 release 函数。
//
// 所有拒绝路径均不修改 active；已在途执行中的请求不受后续 GPU 暂停或过期影响。
func (a *Admission) Acquire() (func(), error) {
	a.mu.Lock()
	if a.draining {
		a.mu.Unlock()
		return nil, ErrDraining
	}
	if a.gpuGuard != nil {
		gpuSnap := a.gpuGuard.Snapshot()
		switch gpuSnap.State {
		case gpuguard.StatePaused:
			a.mu.Unlock()
			return nil, ErrGPUGuard
		case gpuguard.StateStale:
			a.mu.Unlock()
			return nil, ErrGPUStale
		}
	}
	if a.active >= a.maxConcurrency {
		a.mu.Unlock()
		return nil, ErrCapacityFull
	}
	a.active++
	a.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(a.release)
	}, nil
}

// release 归还一个已获取的执行名额。
//
// 不变量说明：release 为未导出方法，仅由 Acquire 在成功递增 active 后创建的 sync.Once 闭包调用，
// 因而每次成功 Acquire 与 release 严格一一对应，调用方重复调用释放闭包已在 sync.Once 层拦截。
// 这里保留 active > 0 防御判断仅用于避免极端内部编码错误导致计数下溢为负数，
// 不为此引入不必要的 panic 或额外日志依赖；测试侧始终断言全部完成后 active == 0。
func (a *Admission) release() {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.active > 0 {
		a.active--
	}
	if a.draining && a.active == 0 && !a.drainedClosed {
		close(a.drainedCh)
		a.drainedClosed = true
	}
}

// BeginDrain 将 Worker 标记为排空状态并不可逆地停止接收新请求，但不中断已在执行的任务。
// 多次调用幂等安全；若此时已无在途任务，立即关闭 drainedCh。
func (a *Admission) BeginDrain() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.draining = true
	if a.active == 0 && !a.drainedClosed {
		close(a.drainedCh)
		a.drainedClosed = true
	}
}

// WaitDrained 阻塞等待排空完成（BeginDrain 已调用且 active 归零），或因 ctx 取消/超时提前返回。
func (a *Admission) WaitDrained(ctx context.Context) error {
	select {
	case <-a.drainedCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot 在同一把锁保护下返回当前容量、排空与 GPU 保护的一致快照，供 GetStatus RPC 使用。
// accepting_requests 由 !draining && gpuSnap.Accepting() 唯一派生：
// 瞬时并发满载时仍为 true，而 draining、GPU PAUSED 或 STALE 时为 false；
// 即使 draining 期间 GPU 样本恢复为 OK，accepting_requests 也绝不会翻回 true。
func (a *Admission) Snapshot() Snapshot {
	a.mu.Lock()
	defer a.mu.Unlock()

	gpuSnap := gpuguard.DisabledSnapshot()
	if a.gpuGuard != nil {
		gpuSnap = a.gpuGuard.Snapshot()
	}

	return Snapshot{
		MaxConcurrency:    a.maxConcurrency,
		ActiveRequests:    a.active,
		AcceptingRequests: !a.draining && gpuSnap.Accepting(),
		Draining:          a.draining,
		GPU:               gpuSnap,
	}
}
