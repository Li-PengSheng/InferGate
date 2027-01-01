// Package scheduler 实现 InferGate Gateway 的单层有界 FIFO 排队调度、模型池并发控制与推理实例本地容量原子预留。
//
// 边界说明：
//   - 本包仅依赖 Go 标准库，严禁引入 Gin、net/http、gRPC、WorkerClient 或具体模型后端；
//   - 本包只维护静态或动态注册实例的本地容量账目，不实现服务发现或健康探测；动态实例由协调层通过 AddInstance/RemoveInstance 更新，探测由 workerclient 负责；
//   - Gateway 只根据本地 local_reserved 计量每个实例的已预留容量，绝不依赖 Worker 远端 active_requests 快照；
//   - 每个模型池由单个调度循环 goroutine 串行维护等待队列、超时淘汰与队首派发，不为每个等待请求新建 goroutine，
//     也不通过带缓冲的提交通道隐式扩大队列容量；
//   - 调度循环与 Submit 等待路径均不执行网络 I/O 或日志回调，杜绝外部 I/O 阻塞容量释放、取消与停机退出。
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// MaxQueueCapacity 限制单池配置的最大等待队列容量（与 config.MaxGatewayQueueCapacity 对齐），
// 防止不可信超大配置触发整数溢出或内存膨胀。队列切片按需动态增长，空闲时不按上限预分配。
const MaxQueueCapacity = 65536

// 调度器结构化错误，供 Gateway 精确映射为 429 / 503 / 504 或客户端 cancelled 语义。
var (
	// ErrPoolNotFound 表示请求的模型池名称未在调度器中注册。
	ErrPoolNotFound = errors.New("scheduler: pool not found")
	// ErrQueueFull 表示模型池单层有界 FIFO 等待队列已满（QueueCapacity > 0）。
	ErrQueueFull = errors.New("scheduler: pool queue full")
	// ErrCapacityFull 表示显式禁用排队（QueueCapacity == 0）且当前无可用并发容量。
	ErrCapacityFull = errors.New("scheduler: pool capacity full")
	// ErrQueueTimeout 表示请求在等待队列中的停留时间超过模型池最大排队时间（且先于总截止时间到期）。
	ErrQueueTimeout = errors.New("scheduler: queue wait timed out")
	// ErrRequestTimeout 表示请求的端到端总截止时间在提交、排队或派发边界已耗尽（或早于/等于排队截止时间到期）。
	ErrRequestTimeout = errors.New("scheduler: request deadline exceeded")
	// ErrNoAvailableBackend 表示本地模型池当前无任何可派发实例，直接拒绝而不误当作瞬时繁忙排队。
	ErrNoAvailableBackend = errors.New("scheduler: no available backend instance")
	// ErrClosed 表示调度器已进入关闭状态，拒绝新提交并立即唤醒未派发的等待任务。
	ErrClosed = errors.New("scheduler: closed")
	// ErrInstanceExists 表示动态注册的实例 ID 已存在（包括等待最后 Lease 释放的 retired 账目）。
	ErrInstanceExists = errors.New("scheduler: instance already exists")
	// ErrInstanceNotFound 表示动态查询或删除的实例不在当前账目中。
	ErrInstanceNotFound = errors.New("scheduler: instance not found")
)

// UnavailableReason 描述推理实例不可派发的结构化原因，
// 用于在 Gateway 预筛阶段尽可能保留 D1 既有 GPU_GUARD / GPU_STALE 语义（混合故障归类为 worker_unavailable）。
type UnavailableReason string

const (
	// UnavailableReasonNone 表示实例可用。
	UnavailableReasonNone UnavailableReason = ""
	// UnavailableReasonUnavailable 表示实例未就绪、离线、排空或出现传输不可用故障。
	UnavailableReasonUnavailable UnavailableReason = "worker_unavailable"
	// UnavailableReasonGPUGuard 表示实例因 GPU 显存高水位保护暂停接流。
	UnavailableReasonGPUGuard UnavailableReason = "gpu_guard"
	// UnavailableReasonGPUStale 表示实例启用 GPU 保护但缺少有效或新鲜显存样本。
	UnavailableReasonGPUStale UnavailableReason = "gpu_stale"
)

// BackendUnavailableError 包装 ErrNoAvailableBackend 并携带全池不可派发的归类原因。
// errors.Is(err, ErrNoAvailableBackend) 始终为 true，保证与既有调度错误契约完全兼容。
type BackendUnavailableError struct {
	Reason UnavailableReason
}

func (e *BackendUnavailableError) Error() string {
	if e == nil || e.Reason == UnavailableReasonNone {
		return ErrNoAvailableBackend.Error()
	}
	return fmt.Sprintf("%s (%s)", ErrNoAvailableBackend.Error(), e.Reason)
}

func (e *BackendUnavailableError) Unwrap() error {
	return ErrNoAvailableBackend
}

// InstanceHealthUpdate 描述某实例一次健康探测或推理故障产生的可用性更新。
//   - Version 为每实例单调递增版本号（0 表示无版本直接更新；> 0 时调度器在 capMu 内
//     拒绝 <= 当前版本的过期乱序更新，彻底消除 Prober 解锁与实际发布之间的竞争窗口）；
//   - StatusValidUntil / GPUValidUntil 为该样本的绝对有效截止时间（零值表示不施加对应截止检查），
//     调度器在 capMu 派发临界区按最新时钟复核，杜绝在两轮探测之间向已过期样本派发请求。
type InstanceHealthUpdate struct {
	Version          uint64
	Available        bool
	Reason           UnavailableReason
	StatusValidUntil time.Time
	GPUValidUntil    time.Time
}

// InstanceConfig 描述一个物理/逻辑推理实例在 Gateway 侧登记的容量账目。
// 多个逻辑模型池可通过引用同一 ID 共享该实例的唯一 local_reserved 计数。
type InstanceConfig struct {
	// ID 为实例稳定唯一标识（D2 为静态配置 ID，F1 动态模式为 Pod UID）。
	ID string
	// Capacity 为该实例在 Gateway 侧允许预留的最大并发请求数（范围 [1, math.MaxInt32]）。
	Capacity int
	// Unavailable 为 true 表示该实例当前已知不可派发（默认 false 表示可用）。
	Unavailable bool
	// UnavailableReason 为实例初始不可用时的结构化原因（Unavailable 为 true 且为空时默认 UnavailableReasonUnavailable）。
	UnavailableReason UnavailableReason
}

// PoolConfig 描述单个模型池的容量与有界 FIFO 等待队列配置。
type PoolConfig struct {
	// Name 为模型池唯一名称（通常对应对外模型别名，如 "mock-chat"、"remote-chat"）。
	Name string
	// Capacity 为该模型池允许同时运行的最大请求数（范围 [1, math.MaxInt32]）。
	Capacity int
	// QueueCapacity 为单层 FIFO 等待队列上限（范围 [0, MaxQueueCapacity]；0 表示显式禁用排队）。
	QueueCapacity int
	// MaxQueueWait 为单次请求在队列中的最长等待时间（QueueCapacity > 0 时必须 > 0；QueueCapacity == 0 时可为 0）。
	MaxQueueWait time.Duration
	// Direct 为 true 表示远程直连池（仅受池运行上限约束，不绑定本地 Worker 实例）；
	// 为 false 表示本地/模拟池，需从静态 InstanceIDs 或动态注册实例中原子预留 local_reserved。
	Direct bool
	// InstanceIDs 为本地池绑定的实例 ID 列表（均须在 Config.Instances 中注册，允许与其他池共享）。
	InstanceIDs []string
	// DynamicInstances 为 true 时该池不接受静态 InstanceIDs，而是接受 AddInstance 注册的动态实例；
	// 每个动态实例绑定全部动态池。未设置时保持 C1/D2 的静态绑定语义。
	DynamicInstances bool
}

// Config 装配整个 Gateway 调度器的全部实例与模型池定义。
type Config struct {
	Instances []InstanceConfig
	Pools     []PoolConfig
	// Now 为可选时钟注入（默认 time.Now），便于测试可控时间边界。
	// 约束：因为容量预留临界区（capMu）内会调用 Now 复核截止时间，Now 必须是纯粹、快速、
	// 不可重入的时间读取操作，严禁在 Now 内回调 Scheduler 方法、执行网络 I/O 或阻塞等待。
	Now func() time.Time
}

// PoolSnapshot 描述单个模型池某一时刻的一致容量快照。
type PoolSnapshot struct {
	Name          string
	Capacity      int
	Running       int
	QueueCapacity int
	Queued        int
	Closed        bool
}

// InstanceSnapshot 描述单个推理实例的本地预留账目快照（仅记录 Gateway 侧 local_reserved）。
type InstanceSnapshot struct {
	ID            string
	Capacity      int
	LocalReserved int
	Available     bool
}

// Lease 表示一次成功的原子容量预留凭证。
//
// 所有权约定：
//   - 仅当 Submit 返回 err == nil 时颁发 Lease，调用方负责在后端执行真正结束后调用 Release()；
//   - Release() 内部由 sync.Once 保护，重复调用幂等安全、绝不造成容量下溢或误放行额外任务；
//   - Release() 仅在短暂内存锁内归还池与实例名额并发送非阻塞唤醒信号，即使在 Scheduler.Close() 后调用也不会死锁。
type Lease struct {
	pool *poolState
	inst *instanceAccount
	once sync.Once
}

// InstanceID 返回本次预留绑定的实例 ID（远程直连池为空字符串）。
func (l *Lease) InstanceID() string {
	if l == nil || l.inst == nil {
		return ""
	}
	return l.inst.id
}

// Release 唯一、幂等地归还本次预留的池容量与实例 local_reserved 容量，并立即唤醒相关等待池。
func (l *Lease) Release() {
	if l == nil || l.pool == nil {
		return
	}
	l.once.Do(func() {
		l.pool.releaseLease(l.inst)
	})
}

type instanceAccount struct {
	id                string
	capacity          int
	localReserved     int
	available         bool
	unavailableReason UnavailableReason
	healthVersion     uint64
	statusValidUntil  time.Time
	gpuValidUntil     time.Time
	// retired 为 true 后实例不再接受健康更新或新派发，保留到最后一个 Lease 释放；由 capMu 保护。
	retired bool
	// drainCh 在 RemoveInstance 时创建，最后 Lease 释放时关闭；nil 表示尚未 retired。
	drainCh chan struct{}
	// pools 在实例发布前确定（New 或 AddInstance 内一次性构建），此后只读；释放时直接遍历唤醒，无需每次分配切片。
	pools      []*poolState
	wakeCursor int
}

// effectiveAvailabilityLocked 在持有 capMu 的前提下按最新时间复核实例是否真正可派发：
//   - 显式不可用或容量 <= 0 -> 不可派发；
//   - 状态采样时间已超过 5 秒有效截止时间（now.After(statusValidUntil)）-> 不可派发（worker_unavailable）；
//   - GPU 样本时间已超过 5 秒有效截止时间（now.After(gpuValidUntil)）-> 不可派发（gpu_stale）。
func (inst *instanceAccount) effectiveAvailabilityLocked(now time.Time) (bool, UnavailableReason) {
	if inst.retired || !inst.available || inst.capacity <= 0 {
		if inst.unavailableReason == UnavailableReasonNone {
			return false, UnavailableReasonUnavailable
		}
		return false, inst.unavailableReason
	}
	if !inst.statusValidUntil.IsZero() && now.After(inst.statusValidUntil) {
		return false, UnavailableReasonUnavailable
	}
	if !inst.gpuValidUntil.IsZero() && now.After(inst.gpuValidUntil) {
		return false, UnavailableReasonGPUStale
	}
	return true, UnavailableReasonNone
}

// earliestExpiryLocked 返回实例当前已设置的状态/GPU 有效截止时间中的较早者（零值表示无截止时间）。
func (inst *instanceAccount) earliestExpiryLocked() time.Time {
	switch {
	case inst.statusValidUntil.IsZero():
		return inst.gpuValidUntil
	case inst.gpuValidUntil.IsZero():
		return inst.statusValidUntil
	case inst.statusValidUntil.Before(inst.gpuValidUntil):
		return inst.statusValidUntil
	default:
		return inst.gpuValidUntil
	}
}

// WaitStats 记录单次 SubmitWithStats 的真实排队元信息，供 Gateway 精准统计 queue_wait_seconds。
// 仅当请求真实进入 FIFO 等待队列时 Queued == true；直接派发未入队时 Queued == false 且绝不计入排队耗时。
type WaitStats struct {
	Queued       bool
	WaitDuration time.Duration
}

type acquireResult struct {
	lease *Lease
	stats WaitStats
	err   error
}

type waiter struct {
	ctx          context.Context
	reqDeadline  time.Time
	enqueuedAt   time.Time
	waitDeadline time.Time
	cappedByReq  bool
	// resultCh 容量为 1，由所属 pool.runLoop 写入恰好一次，绝不阻塞调度循环；
	// Submit 在正常返回或 ctx.Done() 取消分支均必须读出该唯一结果，防止已授予 Lease 泄漏。
	resultCh chan acquireResult
}

func (w *waiter) waitStats(now time.Time) WaitStats {
	if w.enqueuedAt.IsZero() {
		return WaitStats{}
	}
	d := now.Sub(w.enqueuedAt)
	if d < 0 {
		d = 0
	}
	return WaitStats{
		Queued:       true,
		WaitDuration: d,
	}
}

// preDispatchErr 检查提交前或已出队派发后（脱离排队阶段）的上下文取消与请求总截止时间。
func (w *waiter) preDispatchErr(now time.Time) error {
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return ErrRequestTimeout
			}
			return context.Canceled
		}
	}
	if !w.reqDeadline.IsZero() && !now.Before(w.reqDeadline) {
		return ErrRequestTimeout
	}
	return nil
}

// waitErr 统一检查等待队列中的任务是否已取消或超期，确保单处维护一致的预算分类规则：
//   - 客户端主动取消（context.Canceled）最高优先，维持 cancelled 契约；
//   - waitDeadline = min(queueDeadline, reqDeadline) 已到达时，严格按先到期预算归类：
//     reqDeadline <= queueDeadline（cappedByReq=true）归类为 ErrRequestTimeout，
//     queueDeadline < reqDeadline（cappedByReq=false）归类为 ErrQueueTimeout（即便此时 reqDeadline 也已过）；
//   - 若调用方 ctx 自身带有更早的 deadline 触发 DeadlineExceeded，归类为 ErrRequestTimeout。
func (w *waiter) waitErr(now time.Time) error {
	if w.ctx != nil && errors.Is(w.ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	if !w.waitDeadline.IsZero() && !now.Before(w.waitDeadline) {
		if w.cappedByReq {
			return ErrRequestTimeout
		}
		return ErrQueueTimeout
	}
	if w.ctx != nil && errors.Is(w.ctx.Err(), context.DeadlineExceeded) {
		return ErrRequestTimeout
	}
	if !w.reqDeadline.IsZero() && !now.Before(w.reqDeadline) {
		return ErrRequestTimeout
	}
	return nil
}

type poolState struct {
	sched *Scheduler

	name         string
	capacity     int
	queueCap     int
	maxQueueWait time.Duration
	direct       bool
	instances    []*instanceAccount

	// 以下字段由 sched.capMu 保护，保证检查+预留、释放与快照读在同一不可分割临界区内完成。
	running int
	queued  int
	closed  bool
	// rrCursor 也由 capMu 保护：动态 AddInstance/RemoveInstance 会在 runLoop 之外调整实例切片。
	rrCursor int

	// 以下字段仅由本池唯一的 runLoop goroutine 串行拥有，不加锁访问。
	waiters []*waiter

	// submitCh 为无缓冲通道，禁止通过缓冲通道隐式扩大队列容量；由 Submit 发送，runLoop 接收。
	submitCh chan *waiter
	// wakeCh 为容量 1 的合并唤醒通道；由 Lease.Release（含跨池共享实例释放）及取消路径非阻塞发送，runLoop 接收。
	wakeCh chan struct{}
	// stopCh 由 Scheduler.Close() 唯一关闭，通知 runLoop 排空全部等待者后退出。
	stopCh chan struct{}
}

// Scheduler 管理 Gateway 全部模型池的有界 FIFO 队列与推理实例的本地预留账目。
type Scheduler struct {
	// capMu 仅保护内存中的运行计数（pool.running）、实例预留（inst.localReserved）与队列深度快照；
	// 严禁在持有 capMu 期间执行网络 I/O、阻塞 channel 发送或调用外部回调。
	capMu     sync.Mutex
	closed    bool
	instances map[string]*instanceAccount
	pools     map[string]*poolState
	// dynamicPools 在 New 完成后只读，列出接受 AddInstance 的池；动态实例绑定其中全部池。
	dynamicPools []*poolState
	now          func() time.Time

	closeOnce sync.Once
	wg        sync.WaitGroup
}

// validateInstanceConfig 集中校验实例 ID、容量与初始不可用原因，供静态 New 与动态 AddInstance 复用。
func validateInstanceConfig(ic InstanceConfig) (UnavailableReason, error) {
	if ic.ID == "" {
		return UnavailableReasonNone, errors.New("scheduler: instance id must not be empty")
	}
	if ic.Capacity <= 0 || ic.Capacity > math.MaxInt32 {
		return UnavailableReasonNone, fmt.Errorf("scheduler: instance %q capacity must be in [1, %d]", ic.ID, math.MaxInt32)
	}
	reason := UnavailableReasonNone
	if ic.Unavailable {
		reason = ic.UnavailableReason
		if reason == UnavailableReasonNone {
			reason = UnavailableReasonUnavailable
		}
	}
	return reason, nil
}

// New 根据静态配置创建并启动 Scheduler。每个已注册模型池启动一个独立的串行调度循环 goroutine，
// 调用方必须负责在停机或测试结束时调用 Close() 停止全部调度循环并等待其退出。
func New(cfg Config) (*Scheduler, error) {
	if len(cfg.Pools) == 0 {
		return nil, errors.New("scheduler: at least one pool must be configured")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	s := &Scheduler{
		instances: make(map[string]*instanceAccount, len(cfg.Instances)),
		pools:     make(map[string]*poolState, len(cfg.Pools)),
		now:       nowFn,
	}

	for _, ic := range cfg.Instances {
		reason, err := validateInstanceConfig(ic)
		if err != nil {
			return nil, err
		}
		if _, dup := s.instances[ic.ID]; dup {
			return nil, fmt.Errorf("scheduler: duplicate instance id %q", ic.ID)
		}
		s.instances[ic.ID] = &instanceAccount{
			id:                ic.ID,
			capacity:          ic.Capacity,
			available:         !ic.Unavailable,
			unavailableReason: reason,
		}
	}

	for _, pc := range cfg.Pools {
		if pc.Name == "" {
			return nil, errors.New("scheduler: pool name must not be empty")
		}
		if _, dup := s.pools[pc.Name]; dup {
			return nil, fmt.Errorf("scheduler: duplicate pool name %q", pc.Name)
		}
		if pc.Capacity <= 0 || pc.Capacity > math.MaxInt32 {
			return nil, fmt.Errorf("scheduler: pool %q capacity must be in [1, %d]", pc.Name, math.MaxInt32)
		}
		if pc.QueueCapacity < 0 || pc.QueueCapacity > MaxQueueCapacity {
			return nil, fmt.Errorf("scheduler: pool %q queue capacity must be in [0, %d]", pc.Name, MaxQueueCapacity)
		}
		if pc.QueueCapacity > 0 && pc.MaxQueueWait <= 0 {
			return nil, fmt.Errorf("scheduler: pool %q max queue wait must be positive when queueing is enabled", pc.Name)
		}
		if pc.Direct && len(pc.InstanceIDs) > 0 {
			return nil, fmt.Errorf("scheduler: direct pool %q must not bind worker instances", pc.Name)
		}
		if pc.Direct && pc.DynamicInstances {
			return nil, fmt.Errorf("scheduler: direct pool %q must not accept dynamic worker instances", pc.Name)
		}
		if pc.DynamicInstances && len(pc.InstanceIDs) > 0 {
			return nil, fmt.Errorf("scheduler: dynamic pool %q must not bind static instance ids", pc.Name)
		}

		p := &poolState{
			sched:        s,
			name:         pc.Name,
			capacity:     pc.Capacity,
			queueCap:     pc.QueueCapacity,
			maxQueueWait: pc.MaxQueueWait,
			direct:       pc.Direct,
			submitCh:     make(chan *waiter),
			wakeCh:       make(chan struct{}, 1),
			stopCh:       make(chan struct{}),
		}

		if !pc.Direct {
			seenInst := make(map[string]struct{}, len(pc.InstanceIDs))
			for _, id := range pc.InstanceIDs {
				if _, dup := seenInst[id]; dup {
					return nil, fmt.Errorf("scheduler: pool %q references duplicate instance %q", pc.Name, id)
				}
				inst, ok := s.instances[id]
				if !ok {
					return nil, fmt.Errorf("scheduler: pool %q references unknown instance %q", pc.Name, id)
				}
				seenInst[id] = struct{}{}
				p.instances = append(p.instances, inst)
				inst.pools = append(inst.pools, p)
			}
		}

		s.pools[pc.Name] = p
		if pc.DynamicInstances {
			s.dynamicPools = append(s.dynamicPools, p)
		}
	}

	// 所有池与共享实例关联关系冻结后，再启动每个池唯一的调度循环 goroutine：
	// 退出条件为 s.Close() 关闭 p.stopCh，由 s.wg 统一等待全部循环退出。
	for _, p := range s.pools {
		s.wg.Add(1)
		go func(pool *poolState) {
			defer s.wg.Done()
			pool.runLoop()
		}(p)
	}

	return s, nil
}

// AddInstance 将一个新实例原子注册到全部动态模型池。
// 调用方必须在实例通过连续健康确认前保持 Unavailable=true；本方法只登记账目，不发起探测或拨号。
// 实例 ID 必须唯一（等待最后 Lease 释放的 retired 账目仍占用 ID）；已关闭的调度器拒绝新增。
func (s *Scheduler) AddInstance(ic InstanceConfig) error {
	if s == nil {
		return ErrClosed
	}
	reason, err := validateInstanceConfig(ic)
	if err != nil {
		return err
	}
	s.capMu.Lock()
	if s.closed {
		s.capMu.Unlock()
		return ErrClosed
	}
	if len(s.dynamicPools) == 0 {
		s.capMu.Unlock()
		return errors.New("scheduler: no dynamic instance pool registered")
	}
	if _, dup := s.instances[ic.ID]; dup {
		s.capMu.Unlock()
		return ErrInstanceExists
	}
	inst := &instanceAccount{
		id:                ic.ID,
		capacity:          ic.Capacity,
		available:         !ic.Unavailable,
		unavailableReason: reason,
		pools:             make([]*poolState, 0, len(s.dynamicPools)),
	}
	for _, p := range s.dynamicPools {
		p.instances = append(p.instances, inst)
		inst.pools = append(inst.pools, p)
	}
	s.instances[ic.ID] = inst
	pools := inst.pools
	s.capMu.Unlock()
	// 初始不可用实例不会改变可用性，但仍唤醒各池，保证调用方传入可用配置时等待者立即被评估。
	for _, p := range pools {
		p.signalWake()
	}
	return nil
}

// RemoveInstance 在单一 capMu 临界区内把实例从所有绑定池和可派发集合移除，并返回一个在最后一个 Lease
// 释放时关闭的 drain channel。删除后实例保留原 Lease 的容量账目、解析能力与连接，直到 drain 完成；
// 本方法不关闭连接，也不清除任何尚未释放的 local_reserved。重复删除 retired 实例返回同一个 channel。
func (s *Scheduler) RemoveInstance(id string) (<-chan struct{}, error) {
	if s == nil {
		return nil, ErrInstanceNotFound
	}
	s.capMu.Lock()
	inst, ok := s.instances[id]
	if !ok {
		s.capMu.Unlock()
		return nil, ErrInstanceNotFound
	}
	if inst.retired {
		ch := inst.drainCh
		s.capMu.Unlock()
		return ch, nil
	}
	inst.retired = true
	inst.available = false
	inst.unavailableReason = UnavailableReasonUnavailable
	inst.statusValidUntil = time.Time{}
	inst.gpuValidUntil = time.Time{}
	for _, p := range inst.pools {
		p.removeInstanceLocked(inst)
	}
	ch := make(chan struct{})
	inst.drainCh = ch
	if inst.localReserved == 0 {
		delete(s.instances, id)
		close(ch)
	}
	pools := inst.pools
	s.capMu.Unlock()
	for _, p := range pools {
		p.signalWake()
	}
	return ch, nil
}

// UpdateInstanceCapacity 在 capMu 内更新活跃实例容量，保留健康状态、排队顺序与既有 local_reserved。
// 降容不会抢占在途请求；只有 local_reserved 低于新容量时才允许继续派发。
func (s *Scheduler) UpdateInstanceCapacity(id string, capacity int) error {
	if s == nil {
		return ErrInstanceNotFound
	}
	if capacity <= 0 || capacity > math.MaxInt32 {
		return fmt.Errorf("scheduler: instance %q capacity must be in [1, %d]", id, math.MaxInt32)
	}
	s.capMu.Lock()
	if s.closed {
		s.capMu.Unlock()
		return ErrClosed
	}
	inst, ok := s.instances[id]
	if !ok || inst.retired {
		s.capMu.Unlock()
		return ErrInstanceNotFound
	}
	inst.capacity = capacity
	pools := inst.pools
	s.capMu.Unlock()
	for _, p := range pools {
		p.signalWake()
	}
	return nil
}

// removeInstanceLocked 在已持有 capMu 时从池实例切片移除实例并调整轮转游标，保持其余实例顺序不变。
func (p *poolState) removeInstanceLocked(inst *instanceAccount) {
	for i, candidate := range p.instances {
		if candidate != inst {
			continue
		}
		n := len(p.instances)
		copy(p.instances[i:], p.instances[i+1:])
		p.instances[n-1] = nil
		p.instances = p.instances[:n-1]
		if len(p.instances) == 0 {
			p.rrCursor = 0
			return
		}
		if i < p.rrCursor {
			p.rrCursor--
		}
		if p.rrCursor >= len(p.instances) {
			p.rrCursor = 0
		}
		return
	}
}

// Submit 向指定模型池提交一次推理执行申请，阻塞等待直至原子取得 Lease、被拒绝、排队超时、总超时、取消或调度器关闭。
func (s *Scheduler) Submit(ctx context.Context, poolName string, reqDeadline time.Time) (*Lease, error) {
	lease, _, err := s.SubmitWithStats(ctx, poolName, reqDeadline)
	return lease, err
}

// SubmitWithStats 在 Submit 基础上返回精确的真实排队元信息（WaitStats），
// 无需引入入队同步回调或逐请求通知协程，在取消竞争与停机场景下亦保证每个真实排队请求恰好结算一次。
func (s *Scheduler) SubmitWithStats(ctx context.Context, poolName string, reqDeadline time.Time) (*Lease, WaitStats, error) {
	if s == nil {
		return nil, WaitStats{}, ErrClosed
	}
	p, ok := s.pools[poolName]
	if !ok {
		return nil, WaitStats{}, ErrPoolNotFound
	}

	select {
	case <-p.stopCh:
		return nil, WaitStats{}, ErrClosed
	default:
	}

	w := &waiter{
		ctx:         ctx,
		reqDeadline: reqDeadline,
		resultCh:    make(chan acquireResult, 1),
	}
	if err := w.preDispatchErr(s.now()); err != nil {
		return nil, WaitStats{}, err
	}

	// 阶段 1：同步移交给池调度循环（submitCh 无缓冲，杜绝隐式扩大等待队列）。
	select {
	case p.submitCh <- w:
	case <-p.stopCh:
		return nil, WaitStats{}, ErrClosed
	case <-ctx.Done():
		return nil, WaitStats{}, w.preDispatchErr(s.now())
	}

	// 阶段 2：等待调度循环写入唯一结果，或响应请求取消。
	select {
	case res := <-w.resultCh:
		if res.lease != nil {
			// 派发与取消/总超时边界复核：若调用方恰好已取消或总预算耗尽，立即归还名额，绝不进入后端。
			if err := w.preDispatchErr(s.now()); err != nil {
				res.lease.Release()
				return nil, res.stats, err
			}
			return res.lease, res.stats, nil
		}
		return nil, res.stats, res.err

	case <-ctx.Done():
		// 唤醒 runLoop 及时通过 ctx.Err() 将 w 移出队列，并回收唯一 resultCh 以防已授予的 Lease 泄漏。
		p.signalWake()
		res := <-w.resultCh
		if res.lease != nil {
			res.lease.Release()
			return nil, res.stats, w.preDispatchErr(s.now())
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil, res.stats, context.Canceled
		}
		if res.err != nil {
			return nil, res.stats, res.err
		}
		return nil, res.stats, w.preDispatchErr(s.now())
	}
}

// Close 幂等地停止所有模型池的调度循环并等待其完全退出。
//
// 有界退出范围：调度循环内不含网络 I/O 或阻塞外部回调，关闭 stopCh 后各池立即排空等待者并退出；
// 已派发的在途请求仍持有 Lease，在其执行完毕后调用 lease.Release() 依然安全无死锁。
func (s *Scheduler) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.capMu.Lock()
		s.closed = true
		for _, p := range s.pools {
			p.closed = true
		}
		s.capMu.Unlock()

		for _, p := range s.pools {
			close(p.stopCh)
		}
		s.wg.Wait()
	})
	return nil
}

// Ready 报告调度器是否仍接受新请求：New 成功返回后为 true，Close 开始关闭准入后立即为 false。
// 与 Submit/Close 共享 capMu，仅读取内存关闭标志；不检查实例健康、池容量或队列状态，也不执行 I/O。
func (s *Scheduler) Ready() bool {
	if s == nil {
		return false
	}
	s.capMu.Lock()
	ready := !s.closed
	s.capMu.Unlock()
	return ready
}

// PoolNames 返回已注册的全部模型池名称（s.pools 初始化后只读，用于 Prometheus Collector 枚举）。
func (s *Scheduler) PoolNames() []string {
	if s == nil {
		return nil
	}
	names := make([]string, 0, len(s.pools))
	for name := range s.pools {
		names = append(names, name)
	}
	return names
}

// PoolMetricsSnapshot 返回指定模型池的即时运行数与排队深度（直接满足 observability.PoolStateReader）。
func (s *Scheduler) PoolMetricsSnapshot(poolName string) (running int, queued int, ok bool) {
	snap, found := s.PoolSnapshot(poolName)
	if !found {
		return 0, 0, false
	}
	return snap.Running, snap.Queued, true
}

// PoolSnapshot 返回指定模型池的一致性容量快照。
func (s *Scheduler) PoolSnapshot(poolName string) (PoolSnapshot, bool) {
	if s == nil {
		return PoolSnapshot{}, false
	}
	p, ok := s.pools[poolName]
	if !ok {
		return PoolSnapshot{}, false
	}
	s.capMu.Lock()
	snap := PoolSnapshot{
		Name:          p.name,
		Capacity:      p.capacity,
		Running:       p.running,
		QueueCapacity: p.queueCap,
		Queued:        p.queued,
		Closed:        p.closed,
	}
	s.capMu.Unlock()
	return snap, true
}

// UpdateInstanceHealth 在单一 capMu 临界区内以单调版本号更新实例可用状态与样本有效截止时间，
// 并立即唤醒关联模型池调度循环。
//
// 关键不变量：
//   - 若 update.Version > 0 且 <= inst.healthVersion，直接拒绝该乱序旧更新，
//     彻底防止“探测通过 version 校验并解锁 -> ReportFailure 隔离 -> 迟到探测通知重新开放节点”的发布竞争；
//   - 仅更新可用状态、原因与有效截止时间，绝不销毁在途 Lease 或清零 local_reserved；
//   - 调度器已 Close 后拒绝将任何实例重新置为可用；
//   - 锁外发送非阻塞 wakeCh 信号：恢复可用时立即派发队首；全部不可用时立即唤醒调度循环快速拒绝排队任务。
func (s *Scheduler) UpdateInstanceHealth(instanceID string, update InstanceHealthUpdate) bool {
	if s == nil {
		return false
	}

	s.capMu.Lock()
	inst, ok := s.instances[instanceID]
	if !ok || inst.retired {
		s.capMu.Unlock()
		return false
	}
	if update.Version > 0 && update.Version <= inst.healthVersion {
		s.capMu.Unlock()
		return false
	}
	if s.closed && update.Available {
		s.capMu.Unlock()
		return false
	}
	if update.Version > 0 {
		inst.healthVersion = update.Version
	}
	if update.Available {
		inst.available = true
		inst.unavailableReason = UnavailableReasonNone
		inst.statusValidUntil = update.StatusValidUntil
		inst.gpuValidUntil = update.GPUValidUntil
	} else {
		inst.available = false
		reason := update.Reason
		if reason == UnavailableReasonNone {
			reason = UnavailableReasonUnavailable
		}
		inst.unavailableReason = reason
		inst.statusValidUntil = time.Time{}
		inst.gpuValidUntil = time.Time{}
	}
	s.capMu.Unlock()

	for _, p := range inst.pools {
		p.signalWake()
	}
	return true
}

// InstanceSnapshot 返回指定推理实例的 Gateway 本地预留账目快照。
func (s *Scheduler) InstanceSnapshot(instanceID string) (InstanceSnapshot, bool) {
	if s == nil {
		return InstanceSnapshot{}, false
	}
	s.capMu.Lock()
	inst, ok := s.instances[instanceID]
	if !ok {
		s.capMu.Unlock()
		return InstanceSnapshot{}, false
	}
	avail, _ := inst.effectiveAvailabilityLocked(s.now())
	snap := InstanceSnapshot{
		ID:            inst.id,
		Capacity:      inst.capacity,
		LocalReserved: inst.localReserved,
		Available:     avail,
	}
	s.capMu.Unlock()
	return snap, true
}

func (p *poolState) signalWake() {
	select {
	case p.wakeCh <- struct{}{}:
	default:
	}
}

// releaseLease 在单一临界区内归还池运行数与共享实例 local_reserved，并锁外非阻塞唤醒关联等待池。
func (p *poolState) releaseLease(inst *instanceAccount) {
	p.sched.capMu.Lock()
	if p.running > 0 {
		p.running--
	}
	start := 0
	if inst != nil {
		if inst.localReserved > 0 {
			inst.localReserved--
		}
		// 删除实例只在最后一个 Lease 释放后回收账目；关闭 drain 前先删除 map 项，
		// 保证等待者被唤醒后重新注册同 ID 时不会与旧账目竞争。
		if inst.retired && inst.localReserved == 0 && inst.drainCh != nil {
			if cur, ok := p.sched.instances[inst.id]; ok && cur == inst {
				delete(p.sched.instances, inst.id)
			}
			close(inst.drainCh)
			inst.drainCh = nil
		}
		if n := len(inst.pools); n > 0 {
			start = inst.wakeCursor % n
			inst.wakeCursor = (start + 1) % n
		}
	}
	p.sched.capMu.Unlock()

	if inst == nil {
		p.signalWake()
		return
	}
	// inst.pools 在实例发布（New 或 AddInstance）后不可变，锁外直接按轮转起点非阻塞发送唤醒，避免每次释放分配切片；
	// 轮转仅用于避免固定偏向同一池，不宣称构成严格的跨池公平或绝对无饥饿保证。
	for i := range inst.pools {
		inst.pools[(start+i)%len(inst.pools)].signalWake()
	}
}

// tryReserveFor 在单一不可分割临界区（capMu）内完成停机检查、最新时间与取消复核、
// 可用后端检查以及池运行上限与本地实例 local_reserved 的原子预留。
//
// 关键不变量：
//   - 紧邻容量判断与递增前在 capMu 内再次读取 p.sched.now() 校验截止时间与取消状态
//     （queued=false 使用 preDispatchErr，queued=true 使用 waitErr），彻底消除锁前检查与锁内预留之间的过期窗口；
//   - 只使用 local_reserved 判断实例余量，绝不读取 Worker 远端 active_requests 快照；
//   - 返回 (lease, nil) 表示预留成功；(nil, err) 表示任务已取消/超期/无可用后端/已关闭；
//     (nil, nil) 表示任务有效且后端可用，仅因当前池或实例容量暂满需等待或按策略拒绝。
func (p *poolState) tryReserveFor(w *waiter, queued bool) (*Lease, error) {
	p.sched.capMu.Lock()
	defer p.sched.capMu.Unlock()

	if p.closed {
		return nil, ErrClosed
	}

	now := p.sched.now()
	var err error
	if queued {
		err = w.waitErr(now)
	} else {
		err = w.preDispatchErr(now)
	}
	if err != nil {
		return nil, err
	}

	if p.direct {
		if p.running >= p.capacity {
			return nil, nil
		}
		p.running++
		return &Lease{pool: p}, nil
	}

	// 单次遍历同时判定是否存在可用实例与选取 local_reserved 最小的余量实例（平局按 rrCursor 轮转）。
	n := len(p.instances)
	hasAvailable := false
	var chosen *instanceAccount
	chosenIdx := -1
	if n > 0 {
		start := p.rrCursor % n
		for i := 0; i < n; i++ {
			idx := (start + i) % n
			inst := p.instances[idx]
			if avail, _ := inst.effectiveAvailabilityLocked(now); !avail {
				continue
			}
			hasAvailable = true
			if p.running < p.capacity && inst.localReserved < inst.capacity {
				if chosen == nil || inst.localReserved < chosen.localReserved {
					chosen = inst
					chosenIdx = idx
				}
			}
		}
	}
	if !hasAvailable {
		return nil, p.backendUnavailableErrLocked(now)
	}
	if chosen == nil {
		return nil, nil
	}

	p.rrCursor = (chosenIdx + 1) % n
	p.running++
	chosen.localReserved++
	return &Lease{pool: p, inst: chosen}, nil
}

// backendUnavailableErrLocked 在已持有 capMu 且确认池内无可用实例时计算归类错误：
// 若所有实例均因同一 GPU 原因（gpu_guard 或 gpu_stale）不可用则保留该精确原因（兼容 D1 契约）；
// 若存在混合故障或普通连接不可用则统一归类为 worker_unavailable。
func (p *poolState) backendUnavailableErrLocked(now time.Time) error {
	if len(p.instances) == 0 {
		return &BackendUnavailableError{Reason: UnavailableReasonUnavailable}
	}
	var common UnavailableReason
	for i, inst := range p.instances {
		_, r := inst.effectiveAvailabilityLocked(now)
		if r == UnavailableReasonNone {
			r = UnavailableReasonUnavailable
		}
		if i == 0 {
			common = r
			continue
		}
		if r != common {
			return &BackendUnavailableError{Reason: UnavailableReasonUnavailable}
		}
	}
	if common == UnavailableReasonGPUGuard || common == UnavailableReasonGPUStale {
		return &BackendUnavailableError{Reason: common}
	}
	return &BackendUnavailableError{Reason: UnavailableReasonUnavailable}
}

func (p *poolState) checkAvailableBackendErr() error {
	if p.direct {
		return nil
	}
	p.sched.capMu.Lock()
	defer p.sched.capMu.Unlock()
	now := p.sched.now()
	for _, inst := range p.instances {
		if avail, _ := inst.effectiveAvailabilityLocked(now); avail {
			return nil
		}
	}
	return p.backendUnavailableErrLocked(now)
}

// nextAllUnavailableDeadline 返回当前池全部实例变为不可用的时刻，供已有等待者时复用池级唯一定时器：
//   - direct 远程池或无绑定实例返回零值；
//   - 若存在无显式有效截止时间的健康实例返回零值（不会因快照过期导致全池不可用）；
//   - 若在 dispatchFront 与 armTimer 之间最后一个健康实例恰好已过期（!hasAvailable），
//     返回当前时间 now，触发池级 timer 立即重新执行 dispatchFront 排空等待队列（避免等待者误等至 504），
//     且队列排空后 hasWaiters 为 false，timer 随即停止，不会空转；
//   - 否则返回最晚过期实例的 validUntil + 1ms（越过严格 now.After 边界）。
func (p *poolState) nextAllUnavailableDeadline() time.Time {
	// direct 为初始化后不可变字段，保留锁外快速返回；p.instances 由 capMu 保护，
	// 必须在持锁后读取长度，避免与动态 removeInstanceLocked 改写切片发生数据竞争。
	if p.direct {
		return time.Time{}
	}
	p.sched.capMu.Lock()
	defer p.sched.capMu.Unlock()
	if len(p.instances) == 0 {
		return time.Time{}
	}
	now := p.sched.now()
	var latest time.Time
	hasAvailable := false
	for _, inst := range p.instances {
		if avail, _ := inst.effectiveAvailabilityLocked(now); !avail {
			continue
		}
		hasAvailable = true
		exp := inst.earliestExpiryLocked()
		if exp.IsZero() {
			// 存在无显式有效截止时间的可用实例，不会因快照过期导致全池不可用。
			return time.Time{}
		}
		if latest.IsZero() || exp.After(latest) {
			latest = exp
		}
	}
	if !hasAvailable {
		return now
	}
	// 加 1ms 越过严格 now.After(validUntil) 边界，避免定时器提前于 validUntil 触发导致空转。
	return latest.Add(time.Millisecond)
}

func (p *poolState) setQueued(n int) {
	p.sched.capMu.Lock()
	p.queued = n
	p.sched.capMu.Unlock()
}

// runLoop 是单个模型池唯一的串行调度循环 goroutine。
// 退出条件：p.stopCh 关闭；退出前排空全部等待者返回 ErrClosed 并停止内部定时器，由 Scheduler.wg 等待回收。
// 每一步派发、淘汰与定时器重设均按最新时间（p.sched.now()）核对，绝不复用调度事件早期的过期时间快照。
func (p *poolState) runLoop() {
	var (
		timer  *time.Timer
		timerC <-chan time.Time
	)
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerC = nil
		}
	}
	armTimer := func(earliest time.Time, hasWaiters bool) {
		stopTimer()
		if !hasWaiters {
			return
		}
		if expiry := p.nextAllUnavailableDeadline(); !expiry.IsZero() && expiry.Before(earliest) {
			earliest = expiry
		}
		d := earliest.Sub(p.sched.now())
		if d < 0 {
			d = 0
		}
		if timer == nil {
			timer = time.NewTimer(d)
		} else {
			timer.Reset(d)
		}
		timerC = timer.C
	}
	defer stopTimer()

	for {
		select {
		case <-p.stopCh:
			p.drainOnClose()
			return

		case cmd := <-p.submitCh:
			// 停机优先：若 stopCh 同时就绪，立即拒绝并排空退出。
			select {
			case <-p.stopCh:
				cmd.resultCh <- acquireResult{err: ErrClosed}
				p.drainOnClose()
				return
			default:
			}
			// 提交前先淘汰已失效等待者以释放真实队列空位，再处理提交、尝试队首派发并按最新时间重设定时器。
			p.evictInactive()
			p.handleSubmit(cmd)
			p.dispatchFront()
			earliest, ok := p.evictInactive()
			armTimer(earliest, ok)

		case <-p.wakeCh:
			p.dispatchFront()
			earliest, ok := p.evictInactive()
			armTimer(earliest, ok)

		case <-timerC:
			timerC = nil
			p.dispatchFront()
			earliest, ok := p.evictInactive()
			armTimer(earliest, ok)
		}
	}
}

func (p *poolState) handleSubmit(cmd *waiter) {
	// 严格 FIFO：仅当当前队列无合法等待队首时，才允许新请求在单一临界区内直接原子预留派发；
	// 避免后来者抢占刚刚空出的名额而绕过已排队的队首。
	if len(p.waiters) == 0 {
		lease, err := p.tryReserveFor(cmd, false)
		if err != nil {
			cmd.resultCh <- acquireResult{err: err}
			return
		}
		if lease != nil {
			cmd.resultCh <- acquireResult{lease: lease}
			return
		}
	} else {
		if err := cmd.preDispatchErr(p.sched.now()); err != nil {
			cmd.resultCh <- acquireResult{err: err}
			return
		}
		if err := p.checkAvailableBackendErr(); err != nil {
			cmd.resultCh <- acquireResult{err: err}
			return
		}
	}

	// 显式禁用排队（QueueCapacity == 0）：有容量直派，无容量立即拒绝，不进入等待队列。
	if p.queueCap == 0 {
		cmd.resultCh <- acquireResult{err: ErrCapacityFull}
		return
	}
	if len(p.waiters) >= p.queueCap {
		cmd.resultCh <- acquireResult{err: ErrQueueFull}
		return
	}

	// 入队时基于最新时间计算排队截止时间 min(enqNow + MaxQueueWait, reqDeadline)，严禁延长总截止时间。
	enqNow := p.sched.now()
	if err := cmd.preDispatchErr(enqNow); err != nil {
		cmd.resultCh <- acquireResult{err: err}
		return
	}
	cmd.enqueuedAt = enqNow
	queueDeadline := enqNow.Add(p.maxQueueWait)
	cmd.waitDeadline = queueDeadline
	cmd.cappedByReq = false
	if !cmd.reqDeadline.IsZero() && !queueDeadline.Before(cmd.reqDeadline) {
		cmd.waitDeadline = cmd.reqDeadline
		cmd.cappedByReq = true
	}

	p.waiters = append(p.waiters, cmd)
	p.setQueued(len(p.waiters))
}

// evictInactive 在单次扫描中清理所有已取消或已超期的等待任务，并同时返回剩余任务的最早等待截止时间。
func (p *poolState) evictInactive() (earliest time.Time, hasWaiters bool) {
	if len(p.waiters) == 0 {
		return time.Time{}, false
	}
	kept := p.waiters[:0]
	for _, w := range p.waiters {
		now := p.sched.now()
		if err := w.waitErr(now); err != nil {
			w.resultCh <- acquireResult{stats: w.waitStats(now), err: err}
			continue
		}
		kept = append(kept, w)
		if !hasWaiters || w.waitDeadline.Before(earliest) {
			earliest = w.waitDeadline
			hasWaiters = true
		}
	}
	for i := len(kept); i < len(p.waiters); i++ {
		p.waiters[i] = nil
	}
	if len(kept) == 0 {
		p.waiters = nil
	} else {
		p.waiters = kept
	}
	p.setQueued(len(p.waiters))
	return earliest, hasWaiters
}

// dispatchFront 严格按 FIFO 顺序尝试为队首任务原子预留容量；队首无法派发时立即停止，禁止插队。
// 所有时间、取消、后端可用性与容量预留均在 tryReserveFor 的单一 capMu 临界区内完成，消除锁前检查窗口。
func (p *poolState) dispatchFront() {
	for len(p.waiters) > 0 {
		head := p.waiters[0]
		lease, err := p.tryReserveFor(head, true)
		if err != nil {
			p.popHead()
			head.resultCh <- acquireResult{stats: head.waitStats(p.sched.now()), err: err}
			continue
		}
		if lease == nil {
			// 队首仍有效且后端可用，仅因池或实例容量暂满：严禁跳过队首派发后续任务。
			return
		}
		p.popHead()
		head.resultCh <- acquireResult{lease: lease, stats: head.waitStats(p.sched.now())}
	}
}

// popHead 以 O(1) 移除队首并立即清空指针引用；队列清空时释放底层数组，头部空洞较大时做轻量压缩。
func (p *poolState) popHead() {
	if len(p.waiters) == 0 {
		return
	}
	p.waiters[0] = nil
	p.waiters = p.waiters[1:]
	if len(p.waiters) == 0 {
		p.waiters = nil
	} else if cap(p.waiters) > 64 && len(p.waiters)*2 < cap(p.waiters) {
		compacted := make([]*waiter, len(p.waiters))
		copy(compacted, p.waiters)
		p.waiters = compacted
	}
	p.setQueued(len(p.waiters))
}

func (p *poolState) drainOnClose() {
	now := p.sched.now()
	for i, w := range p.waiters {
		w.resultCh <- acquireResult{stats: w.waitStats(now), err: ErrClosed}
		p.waiters[i] = nil
	}
	p.waiters = nil
	p.setQueued(0)
}
