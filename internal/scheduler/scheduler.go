// Package scheduler 实现 InferGate Gateway 的单层有界 FIFO 排队调度、模型池并发控制与推理实例本地容量原子预留。
//
// 边界说明：
//   - 本包仅依赖 Go 标准库，严禁引入 Gin、net/http、gRPC、WorkerClient 或具体模型后端；
//   - C1 仅按并发容量做严格 FIFO 调度，不提前实现 C3 工作量预算/优先级老化或 D 阶段动态服务发现与健康轮询；
//   - Gateway 只根据本地 local_reserved 计量每个实例的已预留容量，绝不依赖 Worker 远端 active_requests 快照；
//   - 每个模型池由单个调度循环 goroutine 串行维护等待队列、超时淘汰与队首派发，不为每个等待请求新建 goroutine，
//     也不通过带缓冲的提交通道隐式扩大队列容量；
//   - 调度循环绝不执行网络 I/O 或可能阻塞的外部日志回调；入队观测仅通过可选的非阻塞事件通道发出。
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
)

// EnqueueEvent 描述一次任务实际进入等待队列的脱敏观测事件（不含请求正文或凭据）。
type EnqueueEvent struct {
	Pool       string
	QueueDepth int
}

// InstanceConfig 描述一个物理/逻辑推理实例在 Gateway 侧登记的静态容量账目。
// 多个逻辑模型池可通过引用同一 ID 共享该实例的唯一 local_reserved 计数。
type InstanceConfig struct {
	// ID 为实例稳定唯一标识（C1 为静态配置 ID，后续 F1 为 Pod UID）。
	ID string
	// Capacity 为该实例在 Gateway 侧允许预留的最大并发请求数（范围 [1, math.MaxInt32]）。
	Capacity int
	// Unavailable 为 true 表示该实例当前已知不可派发（默认 false 表示可用）。
	Unavailable bool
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
	// 为 false 表示本地/模拟池，需从 InstanceIDs 绑定的实例中原子预留 local_reserved。
	Direct bool
	// InstanceIDs 为本地池绑定的实例 ID 列表（均须在 Config.Instances 中注册，允许与其他池共享）。
	InstanceIDs []string
}

// Config 装配整个 Gateway 调度器的全部实例与模型池定义。
type Config struct {
	Instances []InstanceConfig
	Pools     []PoolConfig
	// Now 为可选时钟注入（默认 time.Now），便于测试可控时间边界。
	// 约束：因为容量预留临界区（capMu）内会调用 Now 复核截止时间，Now 必须是纯粹、快速、
	// 不可重入的时间读取操作，严禁在 Now 内回调 Scheduler 方法、执行网络 I/O 或阻塞等待。
	Now func() time.Time
	// EnqueueEvents 为可选的非阻塞入队观测通道（由调用方创建与管理，调度器绝不关闭该通道）。
	// 调度循环仅执行非阻塞 select 投递；即使消费端慢、阻塞或完全不消费，事件会被静默丢弃，
	// 绝不阻塞调度循环处理容量释放、请求取消、超时淘汰或 Close()。
	EnqueueEvents chan<- EnqueueEvent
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
	id            string
	capacity      int
	localReserved int
	available     bool
	// pools 保存绑定该实例的全部模型池（Scheduler.New 完成后只读），释放时直接遍历唤醒，无需每次分配切片。
	pools      []*poolState
	wakeCursor int
}

type acquireResult struct {
	lease *Lease
	err   error
}

type waiter struct {
	ctx          context.Context
	reqDeadline  time.Time
	waitDeadline time.Time
	cappedByReq  bool
	// resultCh 容量为 1，由所属 pool.runLoop 写入恰好一次，绝不阻塞调度循环；
	// Submit 在正常返回或 ctx.Done() 取消分支均必须读出该唯一结果，防止已授予 Lease 泄漏。
	resultCh chan acquireResult
	// enqueuedCh 为可选容量 1 通知通道（仅调用方传入 onEnqueued 时创建），
	// 由 runLoop 在任务实际入队时非阻塞写入一次当前队列深度，使日志等观测操作留在调用方 goroutine 执行。
	enqueuedCh chan int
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

	// 以下字段仅由本池唯一的 runLoop goroutine 串行拥有，不加锁访问。
	waiters  []*waiter
	rrCursor int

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
	capMu         sync.Mutex
	instances     map[string]*instanceAccount
	pools         map[string]*poolState
	now           func() time.Time
	enqueueEvents chan<- EnqueueEvent

	closeOnce sync.Once
	wg        sync.WaitGroup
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
		instances:     make(map[string]*instanceAccount, len(cfg.Instances)),
		pools:         make(map[string]*poolState, len(cfg.Pools)),
		now:           nowFn,
		enqueueEvents: cfg.EnqueueEvents,
	}

	for _, ic := range cfg.Instances {
		if ic.ID == "" {
			return nil, errors.New("scheduler: instance id must not be empty")
		}
		if ic.Capacity <= 0 || ic.Capacity > math.MaxInt32 {
			return nil, fmt.Errorf("scheduler: instance %q capacity must be in [1, %d]", ic.ID, math.MaxInt32)
		}
		if _, dup := s.instances[ic.ID]; dup {
			return nil, fmt.Errorf("scheduler: duplicate instance id %q", ic.ID)
		}
		s.instances[ic.ID] = &instanceAccount{
			id:        ic.ID,
			capacity:  ic.Capacity,
			available: !ic.Unavailable,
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

// Submit 向指定模型池提交一次推理执行申请，阻塞等待直至原子取得 Lease、被拒绝、排队超时、总超时、取消或调度器关闭。
//
// 生命周期与取消竞态保证：
//   - 不为等待请求额外派生 goroutine，直接复用当前调用方 goroutine 等待调度结果；
//   - reqDeadline 为从 HTTP 入口计算的端到端总截止时间，绝不在排队结束后重置；
//   - waiter 一旦被 runLoop 接收，runLoop 承诺在派发、淘汰或停机排空时必定写入恰好一次 resultCh；
//   - 因此 ctx.Done() 分支在唤醒 runLoop 后必须等待 res := <-w.resultCh，若 runLoop 恰好已授予 Lease
//     则在此立即调用 lease.Release() 归还容量，严禁非阻塞丢弃导致预留泄漏。
func (s *Scheduler) Submit(ctx context.Context, poolName string, reqDeadline time.Time) (*Lease, error) {
	return s.SubmitWithEnqueueNotify(ctx, poolName, reqDeadline, nil)
}

// SubmitWithEnqueueNotify 与 Submit 语义相同，并在任务实际进入等待队列时于调用方 goroutine
// 触发一次可选的 onEnqueued(queueDepth) 通知（不阻塞调度循环，也不创建额外后台协程）。
func (s *Scheduler) SubmitWithEnqueueNotify(
	ctx context.Context,
	poolName string,
	reqDeadline time.Time,
	onEnqueued func(queueDepth int),
) (*Lease, error) {
	if s == nil {
		return nil, ErrClosed
	}
	p, ok := s.pools[poolName]
	if !ok {
		return nil, ErrPoolNotFound
	}

	select {
	case <-p.stopCh:
		return nil, ErrClosed
	default:
	}

	w := &waiter{
		ctx:         ctx,
		reqDeadline: reqDeadline,
		resultCh:    make(chan acquireResult, 1),
	}
	if onEnqueued != nil {
		w.enqueuedCh = make(chan int, 1)
	}
	if err := w.preDispatchErr(s.now()); err != nil {
		return nil, err
	}

	// 阶段 1：同步移交给池调度循环（submitCh 无缓冲，杜绝隐式扩大等待队列）。
	select {
	case p.submitCh <- w:
	case <-p.stopCh:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, w.preDispatchErr(s.now())
	}

	// 阶段 2：在调用方 goroutine 上等待调度循环写入唯一结果、入队通知或请求取消。
	enqCh := w.enqueuedCh
	for {
		select {
		case depth := <-enqCh:
			enqCh = nil
			if ctx == nil || ctx.Err() == nil {
				onEnqueued(depth)
			}

		case res := <-w.resultCh:
			if res.lease != nil {
				// 派发与取消/总超时边界复核：若调用方恰好已取消或总预算耗尽，立即归还名额，绝不进入后端。
				if err := w.preDispatchErr(s.now()); err != nil {
					res.lease.Release()
					return nil, err
				}
				return res.lease, nil
			}
			return nil, res.err

		case <-ctx.Done():
			// 唤醒 runLoop 及时通过 ctx.Err() 将 w 移出队列，并回收唯一 resultCh 以防已授予的 Lease 泄漏。
			p.signalWake()
			res := <-w.resultCh
			if res.lease != nil {
				res.lease.Release()
				return nil, w.preDispatchErr(s.now())
			}
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, context.Canceled
			}
			if res.err != nil {
				return nil, res.err
			}
			return nil, w.preDispatchErr(s.now())
		}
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

// InstanceSnapshot 返回指定推理实例的 Gateway 本地预留账目快照。
func (s *Scheduler) InstanceSnapshot(instanceID string) (InstanceSnapshot, bool) {
	if s == nil {
		return InstanceSnapshot{}, false
	}
	inst, ok := s.instances[instanceID]
	if !ok {
		return InstanceSnapshot{}, false
	}
	s.capMu.Lock()
	snap := InstanceSnapshot{
		ID:            inst.id,
		Capacity:      inst.capacity,
		LocalReserved: inst.localReserved,
		Available:     inst.available,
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
	// inst.pools 在 Scheduler.New 完成后不可变，锁外直接按轮转起点非阻塞发送唤醒，避免每次释放分配切片；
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
			if !inst.available || inst.capacity <= 0 {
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
		return nil, ErrNoAvailableBackend
	}
	if chosen == nil {
		return nil, nil
	}

	p.rrCursor = (chosenIdx + 1) % n
	p.running++
	chosen.localReserved++
	return &Lease{pool: p, inst: chosen}, nil
}

func (p *poolState) hasAvailableBackend() bool {
	if p.direct {
		return true
	}
	p.sched.capMu.Lock()
	defer p.sched.capMu.Unlock()
	for _, inst := range p.instances {
		if inst.available && inst.capacity > 0 {
			return true
		}
	}
	return false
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
		if !p.hasAvailableBackend() {
			cmd.resultCh <- acquireResult{err: ErrNoAvailableBackend}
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
	queueDeadline := enqNow.Add(p.maxQueueWait)
	cmd.waitDeadline = queueDeadline
	cmd.cappedByReq = false
	if !cmd.reqDeadline.IsZero() && !queueDeadline.Before(cmd.reqDeadline) {
		cmd.waitDeadline = cmd.reqDeadline
		cmd.cappedByReq = true
	}

	p.waiters = append(p.waiters, cmd)
	depth := len(p.waiters)
	p.setQueued(depth)
	if cmd.enqueuedCh != nil {
		select {
		case cmd.enqueuedCh <- depth:
		default:
		}
	}
	if p.sched.enqueueEvents != nil {
		select {
		case p.sched.enqueueEvents <- EnqueueEvent{Pool: p.name, QueueDepth: depth}:
		default:
		}
	}
}

// evictInactive 在单次扫描中清理所有已取消或已超期的等待任务，并同时返回剩余任务的最早等待截止时间。
func (p *poolState) evictInactive() (earliest time.Time, hasWaiters bool) {
	if len(p.waiters) == 0 {
		return time.Time{}, false
	}
	kept := p.waiters[:0]
	for _, w := range p.waiters {
		if err := w.waitErr(p.sched.now()); err != nil {
			w.resultCh <- acquireResult{err: err}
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
			head.resultCh <- acquireResult{err: err}
			continue
		}
		if lease == nil {
			// 队首仍有效且后端可用，仅因池或实例容量暂满：严禁跳过队首派发后续任务。
			return
		}
		p.popHead()
		head.resultCh <- acquireResult{lease: lease}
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
	for i, w := range p.waiters {
		w.resultCh <- acquireResult{err: ErrClosed}
		p.waiters[i] = nil
	}
	p.waiters = nil
	p.setQueued(0)
}
