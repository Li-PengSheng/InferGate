package workerclient

import (
	"context"
	"sync"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// 健康探测与样本新鲜度的 SPEC 第 4 节默认常量。
const (
	DefaultProbeInterval         = 1 * time.Second
	DefaultProbeTimeout          = 1 * time.Second
	DefaultStatusStaleAfter      = 5 * time.Second
	DefaultGPUStaleAfter         = 5 * time.Second
	DefaultMaxFutureSkew         = 5 * time.Second
	RequiredConsecutiveSuccesses = 2
)

// HealthReason 描述实例不可派发的结构化原因，供装配层一对一映射到 Scheduler.UnavailableReason。
type HealthReason string

const (
	ReasonNone        HealthReason = ""
	ReasonUnavailable HealthReason = "worker_unavailable"
	ReasonGPUGuard    HealthReason = "gpu_guard"
	ReasonGPUStale    HealthReason = "gpu_stale"
)

// ProbeTarget 抽象单个 Worker 实例的健康探测能力（标准 gRPC Health + GetStatus），
// 生产环境由共享 ClientConn 的 *Client 直接实现，测试可注入可控桩。
type ProbeTarget interface {
	CheckHealth(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error)
	GetStatus(ctx context.Context) (*inferencev1.StatusResponse, error)
}

// HealthUpdate 描述单个实例单次探测或推理故障产生的完整可用性状态更新。
// Version 为每实例严格单调递增版本号，供调度器在自身临界区内拒绝乱序到达的旧更新。
type HealthUpdate struct {
	Version          uint64
	Available        bool
	Reason           HealthReason
	StatusValidUntil time.Time
	GPUValidUntil    time.Time
}

// AvailabilityCallback 在实例可用性或不可用原因变化时同步通知上层调度器。
type AvailabilityCallback func(instanceID string, update HealthUpdate)

// ProberOption 配置 Prober 的周期、超时与时钟（默认采用 SPEC 常量与真实系统时钟）。
type ProberOption func(*Prober)

// WithProbeInterval 设置探测周期（默认 1s，必须 > 0）。
func WithProbeInterval(d time.Duration) ProberOption {
	return func(p *Prober) {
		if d > 0 {
			p.interval = d
		}
	}
}

// WithProbeTimeout 设置单轮探测（Health + GetStatus）的独立超时上限（默认 1s，必须 > 0）。
func WithProbeTimeout(d time.Duration) ProberOption {
	return func(p *Prober) {
		if d > 0 {
			p.timeout = d
		}
	}
}

// WithProberClock 注入可控时钟（默认 time.Now），用于确定性验证 5 秒过期与未来时间戳边界。
func WithProberClock(now func() time.Time) ProberOption {
	return func(p *Prober) {
		if now != nil {
			p.now = now
		}
	}
}

type instanceProbeState struct {
	id     string
	target ProbeTarget

	// mu 保护该实例的全部探测状态与单调版本号；严禁在持锁期间发起网络 RPC。
	mu                 sync.Mutex
	version            uint64
	consecutiveSuccess int
	available          bool
	reason             HealthReason
	lastWorkerID       string
}

// Prober 为每个静态 Worker 实例运行独立、可取消的串行健康探测循环。
//
// 并发与竞态边界：
//   - 每实例一个独立 goroutine，慢节点绝不串行拖住其他健康节点，同一实例的探测绝不重叠；
//   - 探测发出前在锁内读取 startEpoch；推理 RPC 遭遇真实可用性故障时调用 ReportFailure 递增 epoch
//     并立即通知调度器隔离；若旧探测在故障之后才返回成功，因 epoch != startEpoch 直接丢弃，杜绝覆盖新故障；
//   - 停机时调用 Stop()：先置 stopped=true 禁止任何晚到探测重新开放实例，再取消探测上下文并 wg.Wait() 有界退出。
type Prober struct {
	instances map[string]*instanceProbeState
	onChange  AvailabilityCallback

	interval         time.Duration
	timeout          time.Duration
	statusStaleAfter time.Duration
	gpuStaleAfter    time.Duration
	maxFutureSkew    time.Duration
	now              func() time.Time

	lifeMu  sync.Mutex
	started bool
	stopped bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewProber 创建静态实例集合的健康探测器。所有实例初始均为未就绪（available=false），
// 必须连续通过 RequiredConsecutiveSuccesses（2 次）完整探测（Health SERVING + 有效 GetStatus）后才开放接流。
func NewProber(targets map[string]ProbeTarget, onChange AvailabilityCallback, opts ...ProberOption) *Prober {
	p := &Prober{
		instances:        make(map[string]*instanceProbeState, len(targets)),
		onChange:         onChange,
		interval:         DefaultProbeInterval,
		timeout:          DefaultProbeTimeout,
		statusStaleAfter: DefaultStatusStaleAfter,
		gpuStaleAfter:    DefaultGPUStaleAfter,
		maxFutureSkew:    DefaultMaxFutureSkew,
		now:              time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	for id, target := range targets {
		p.instances[id] = &instanceProbeState{
			id:     id,
			target: target,
			reason: ReasonUnavailable,
		}
	}
	return p
}

// Start 为每个静态实例启动一个独立的后台探测 goroutine。
// 退出条件：父 ctx 取消或调用 Stop()；所有协程退出由 Stop() 内的 wg.Wait() 等待回收。
func (p *Prober) Start(ctx context.Context) {
	p.lifeMu.Lock()
	if p.started || p.stopped {
		p.lifeMu.Unlock()
		return
	}
	p.started = true
	probeCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	for _, inst := range p.instances {
		p.wg.Add(1)
		go func(st *instanceProbeState) {
			defer p.wg.Done()
			p.runInstanceLoop(probeCtx, st)
		}(inst)
	}
	p.lifeMu.Unlock()
}

// Stop 立即阻止后续任何探测结果重新开放实例，取消全部探测循环并等待所有探测协程退出。
func (p *Prober) Stop() {
	p.lifeMu.Lock()
	p.stopped = true
	cancel := p.cancel
	p.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	p.wg.Wait()
}

// IsAvailable 返回指定实例当前的本地探测可用状态（用于测试与诊断）。
func (p *Prober) IsAvailable(instanceID string) bool {
	st, ok := p.instances[instanceID]
	if !ok {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.available
}

// ReportFailure 在推理 RPC 出现真实可用性故障（Unavailable / GPU_GUARD / GPU_STALE）时同步隔离实例。
//
// 关键保证：
//   - 递增 st.epoch，使任何当前在途的旧健康探测在返回时因版本过时而被丢弃；
//   - 清零 consecutiveSuccess 并标记 available=false；
//   - 同步调用 onChange 通知调度器停派，调用方应在归还 Lease 之前调用本方法，避免故障节点被队首立即重选。
func (p *Prober) ReportFailure(instanceID string, reason HealthReason) {
	st, ok := p.instances[instanceID]
	if !ok {
		return
	}
	if reason == ReasonNone {
		reason = ReasonUnavailable
	}

	st.mu.Lock()
	st.version++
	ver := st.version
	st.consecutiveSuccess = 0
	st.available = false
	st.reason = reason
	st.mu.Unlock()

	p.notify(instanceID, HealthUpdate{
		Version:   ver,
		Available: false,
		Reason:    reason,
	})
}

// ProbeOnce 对指定实例执行单轮完整探测（标准 Health + GetStatus），供后台循环与确定性单测共用。
func (p *Prober) ProbeOnce(ctx context.Context, instanceID string) {
	st, ok := p.instances[instanceID]
	if !ok {
		return
	}
	p.probeInstance(ctx, st)
}

func (p *Prober) runInstanceLoop(ctx context.Context, st *instanceProbeState) {
	// 启动后立即执行首次探测，随后用 time.NewTicker 按固定 interval 触发串行探测：
	//   - 避免单次探测耗时叠加到刷新周期（始终贴近 SPEC 1 秒刷新频率）；
	//   - 单协程串行执行，若单轮探测慢于周期则 Ticker 自动丢弃重叠滴答，绝不并发重叠探测同一实例。
	p.probeInstance(ctx, st)

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.probeInstance(ctx, st)
		}
	}
}

func (p *Prober) probeInstance(ctx context.Context, st *instanceProbeState) {
	if ctx.Err() != nil || p.isStopped() {
		return
	}

	st.mu.Lock()
	startVersion := st.version
	st.mu.Unlock()

	probeCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	healthStatus, healthErr := st.target.CheckHealth(probeCtx)
	var (
		statusResp *inferencev1.StatusResponse
		statusErr  error
	)
	if healthErr == nil && healthStatus == healthpb.HealthCheckResponse_SERVING {
		statusResp, statusErr = st.target.GetStatus(probeCtx)
	}

	if ctx.Err() != nil || p.isStopped() {
		return
	}

	now := p.now()
	statusValidUntil, gpuValidUntil, ok, failReason := p.validateProbeResponse(now, healthStatus, healthErr, statusResp, statusErr)

	var (
		shouldNotify bool
		update       HealthUpdate
	)

	st.mu.Lock()
	if st.version != startVersion || p.isStopped() {
		// 探测在途期间发生了推理故障隔离或 Gateway 停机：丢弃旧探测结果，绝不覆盖新状态。
		st.mu.Unlock()
		return
	}

	st.version++
	ver := st.version

	if !ok {
		st.consecutiveSuccess = 0
		st.available = false
		st.reason = failReason
		shouldNotify = true
		update = HealthUpdate{
			Version:   ver,
			Available: false,
			Reason:    failReason,
		}
	} else if st.lastWorkerID != "" && st.lastWorkerID != statusResp.GetWorkerId() {
		// 检测到运行时 Worker 进程身份变化（重启）：不触碰调度器 local_reserved，
		// 强制重新确认连续两次健康探测（本次记为新身份的第 1 次成功，仍保持不可派发）。
		st.lastWorkerID = statusResp.GetWorkerId()
		st.consecutiveSuccess = 1
		st.available = false
		st.reason = ReasonUnavailable
		shouldNotify = true
		update = HealthUpdate{
			Version:   ver,
			Available: false,
			Reason:    ReasonUnavailable,
		}
	} else {
		st.lastWorkerID = statusResp.GetWorkerId()
		st.consecutiveSuccess++
		if st.consecutiveSuccess >= RequiredConsecutiveSuccesses {
			st.available = true
			st.reason = ReasonNone
			shouldNotify = true
			update = HealthUpdate{
				Version:          ver,
				Available:        true,
				Reason:           ReasonNone,
				StatusValidUntil: statusValidUntil,
				GPUValidUntil:    gpuValidUntil,
			}
		} else {
			// 第 1 次成功仍保持未就绪，持续同步不可用状态。
			st.available = false
			st.reason = ReasonUnavailable
			shouldNotify = true
			update = HealthUpdate{
				Version:   ver,
				Available: false,
				Reason:    ReasonUnavailable,
			}
		}
	}
	st.mu.Unlock()

	if shouldNotify {
		p.notify(st.id, update)
	}
}

func (p *Prober) validateProbeResponse(
	now time.Time,
	healthStatus healthpb.HealthCheckResponse_ServingStatus,
	healthErr error,
	resp *inferencev1.StatusResponse,
	statusErr error,
) (statusValidUntil time.Time, gpuValidUntil time.Time, ok bool, reason HealthReason) {
	if healthErr != nil || healthStatus != healthpb.HealthCheckResponse_SERVING {
		return time.Time{}, time.Time{}, false, ReasonUnavailable
	}
	if statusErr != nil || resp == nil {
		return time.Time{}, time.Time{}, false, ReasonUnavailable
	}
	if resp.GetWorkerId() == "" || resp.GetMaxConcurrency() <= 0 {
		return time.Time{}, time.Time{}, false, ReasonUnavailable
	}

	// 校验 Worker 状态采样时间（禁止 0/负值、未来时间戳或超过 5 秒过期）。
	statusTS := resp.GetStatusSampledAtUnixMs()
	if statusTS <= 0 {
		return time.Time{}, time.Time{}, false, ReasonUnavailable
	}
	statusAt := time.UnixMilli(statusTS)
	if statusAt.Sub(now) > p.maxFutureSkew || now.Sub(statusAt) > p.statusStaleAfter {
		return time.Time{}, time.Time{}, false, ReasonUnavailable
	}
	statusValidUntil = statusAt.Add(p.statusStaleAfter)

	// 校验 GPU 保护状态与独立 GPU 样本新鲜度。
	if resp.GetGpuGuardEnabled() {
		switch resp.GetGpuGuardState() {
		case inferencev1.GpuGuardState_GPU_GUARD_STATE_PAUSED:
			return time.Time{}, time.Time{}, false, ReasonGPUGuard
		case inferencev1.GpuGuardState_GPU_GUARD_STATE_STALE:
			return time.Time{}, time.Time{}, false, ReasonGPUStale
		case inferencev1.GpuGuardState_GPU_GUARD_STATE_OK:
			if resp.GpuMemoryUsedBytes == nil || resp.GpuMemoryTotalBytes == nil || resp.GpuSampledAtUnixMs == nil {
				return time.Time{}, time.Time{}, false, ReasonGPUStale
			}
			total := *resp.GpuMemoryTotalBytes
			used := *resp.GpuMemoryUsedBytes
			if total == 0 || used > total {
				return time.Time{}, time.Time{}, false, ReasonGPUStale
			}
			gpuTS := *resp.GpuSampledAtUnixMs
			if gpuTS <= 0 {
				return time.Time{}, time.Time{}, false, ReasonGPUStale
			}
			gpuAt := time.UnixMilli(gpuTS)
			if gpuAt.Sub(now) > p.maxFutureSkew || now.Sub(gpuAt) > p.gpuStaleAfter {
				return time.Time{}, time.Time{}, false, ReasonGPUStale
			}
			gpuValidUntil = gpuAt.Add(p.gpuStaleAfter)
		default:
			return time.Time{}, time.Time{}, false, ReasonGPUStale
		}
	}

	if !resp.GetAcceptingRequests() {
		return time.Time{}, time.Time{}, false, ReasonUnavailable
	}
	return statusValidUntil, gpuValidUntil, true, ReasonNone
}

func (p *Prober) isStopped() bool {
	p.lifeMu.Lock()
	defer p.lifeMu.Unlock()
	return p.stopped
}

func (p *Prober) notify(instanceID string, update HealthUpdate) {
	if p.onChange == nil {
		return
	}
	// 停机后再也不允许将实例重新开放给调度器。
	if update.Available && p.isStopped() {
		return
	}
	p.onChange(instanceID, update)
}
