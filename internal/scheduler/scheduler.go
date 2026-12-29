// Package scheduler 实现 InferGate Gateway 的单层有界 FIFO 排队调度、模型池并发控制与推理实例本地容量原子预留。
//
// 边界说明：
//   - 本包仅依赖 Go 标准库，严禁引入 Gin、net/http、gRPC、WorkerClient 或具体模型后端；
//   - C1 仅按并发容量做严格 FIFO 调度，不提前实现 C3 工作量预算/优先级老化或 D 阶段动态服务发现与健康轮询；
//   - Gateway 只根据本地 local_reserved 计量每个实例的已预留容量，绝不依赖 Worker 远端 active_requests 快照；
//   - 每个模型池由单个调度循环 goroutine 串行维护等待队列、超时淘汰与队首派发，不为每个等待请求新建 goroutine，
//     也不通过带缓冲的提交通道隐式扩大队列容量；
//   - 所有网络 I/O（gRPC、远程 HTTP、SSE 写入）均在调用方拿到 Lease 后于调度循环与锁之外执行。
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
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
	// ErrQueueTimeout 表示请求在等待队列中的停留时间超过模型池最大排队时间（但尚未耗尽总请求截止时间）。
	ErrQueueTimeout = errors.New("scheduler: queue wait timed out")
	// ErrRequestTimeout 表示请求的端到端总截止时间在入队或排队期间已耗尽。
	ErrRequestTimeout = errors.New("scheduler: request deadline exceeded")
	// ErrNoAvailableBackend 表示本地模型池当前无任何可派发实例，直接拒绝而不误当作瞬时繁忙排队。
	ErrNoAvailableBackend = errors.New("scheduler: no available backend instance")
	// ErrClosed 表示调度器已进入关闭状态，拒绝新提交并立即唤醒未派发的等待任务。
	ErrClosed = errors.New("scheduler: closed")
)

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
	// InstanceIDs 为本地池绑定的实例 ID 列表（均须在 SchedulerConfig.Instances 中注册，允许与其他池共享）。
	InstanceIDs []string
}

// Config 装配整个 Gateway 调度器的全部实例与模型池定义。
type Config struct {
	Instances []InstanceConfig
	Pools     []PoolConfig
	// Now 为可选时钟注入（默认 time.Now），便于测试可控时间边界。
	Now func() time.Time
	// OnEnqueue 为可选脱敏观测回调：任务实际进入等待队列时在锁外触发，参数为池名与当前排队深度。
	// 回调必须轻量且不可阻塞调度循环（如仅记录结构化日志或原子计数）。
	OnEnqueue func(pool string, queueDepth int)
}

// PoolSnapshot 描述单个模型池某一时刻的一致容量快照（仅供包级测试与观测使用）。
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
	pool       *poolState
	inst       *instanceAccount
	instanceID string
	once       sync.Once
}

// PoolName 返回本次预留归属的模型池名称。
func (l *Lease) PoolName() string {
	if l == nil || l.pool == nil {
		return ""
	}
	return l.pool.name
}

// InstanceID 返回本次预留绑定的实例 ID（远程直连池为空字符串）。
func (l *Lease) InstanceID() string {
	if l == nil {
		return ""
	}
	return l.instanceID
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
	// pools 保存绑定该实例的全部模型池（构造完成后只读），释放时用于跨池广播唤醒，避免丢失唤醒。
	pools      []*poolState
	wakeCursor int
}

type acquireResult struct {
	lease *Lease
	err   error
}

type waiter struct {
	ctx           context.Context
	reqDeadline   time.Time
	waitDeadline  time.Time
	cappedByReq   bool
	resultCh      chan acquireResult // 容量为 1，仅由所属 pool.runLoop 写入恰好一次，绝不阻塞调度循环。
	abandonedFlag atomic.Bool        // 调用方在 ctx.Done() 时置位，提示 runLoop 立即将其移出队列。
}

func (w *waiter) markAbandoned()    { w.abandonedFlag.Store(true) }
func (w *waiter) isAbandoned() bool { return w.abandonedFlag.Load() }

func (w *waiter) resolve(res acquireResult) {
	w.resultCh <- res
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
	capMu     sync.Mutex
	instances map[string]*instanceAccount
	pools     map[string]*poolState
	now       func() time.Time
	onEnqueue func(pool string, queueDepth int)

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
		instances: make(map[string]*instanceAccount, len(cfg.Instances)),
		pools:     make(map[string]*poolState, len(cfg.Pools)),
		now:       nowFn,
		onEnqueue: cfg.OnEnqueue,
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
//   - 不为等待请求额外派生 goroutine，直接复用当前 HTTP Handler goroutine 等待调度结果；
//   - reqDeadline 为从 HTTP 入口计算的端到端总截止时间，绝不在排队结束后重置；
//   - 若在 ctx.Done() 瞬间调度循环恰好已把 Lease 写入 resultCh，本方法会读取并立即调用 lease.Release()
//     归还容量（同时唤醒队首下一任务），绝不发生预留泄漏。
func (s *Scheduler) Submit(ctx context.Context, poolName string, reqDeadline time.Time) (*Lease, error) {
	if s == nil {
		return nil, ErrClosed
	}
	p, ok := s.pools[poolName]
	if !ok {
		return nil, ErrPoolNotFound
	}

	// 入口前置快速检查：已关闭、已取消或已超总截止时间的请求不进入调度循环。
	select {
	case <-p.stopCh:
		return nil, ErrClosed
	default:
	}
	if err := checkPreSubmitContext(ctx, reqDeadline, s.now()); err != nil {
		return nil, err
	}

	w := &waiter{
		ctx:         ctx,
		reqDeadline: reqDeadline,
		resultCh:    make(chan acquireResult, 1),
	}

	// 阶段 1：同步移交给池调度循环（submitCh 无缓冲，杜绝隐式扩大等待队列）。
	select {
	case p.submitCh <- w:
	case <-p.stopCh:
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, classifyContextErr(ctx, reqDeadline, s.now())
	}

	// 阶段 2：等待调度循环写入唯一结果，或响应请求取消。
	// 一旦 w 进入 runLoop，runLoop 承诺在派发、淘汰或停机排空时必定写入恰好一次 resultCh。
	select {
	case res := <-w.resultCh:
		if res.lease != nil {
			// 派发与取消/总超时边界复核：若调用方恰好已取消或总预算耗尽，立即归还名额，绝不进入后端。
			if err := checkPreSubmitContext(ctx, reqDeadline, s.now()); err != nil {
				res.lease.Release()
				return nil, err
			}
			return res.lease, nil
		}
		return nil, res.err

	case <-ctx.Done():
		// 标记放弃并唤醒调度循环及时把 w 移出队列释放队列名额；
		// 随后必须回收 resultCh 唯一结果：若 runLoop 在看到放弃前已授予 Lease，立即释放归还容量。
		w.markAbandoned()
		p.signalWake()
		res := <-w.resultCh
		if res.lease != nil {
			res.lease.Release()
		}
		return nil, classifyContextErr(ctx, reqDeadline, s.now())
	}
}

// Close 幂等地停止所有模型池的调度循环并等待其完全退出。
//
// 停机语义：
//   - 立即拒绝后续新的 Submit（返回 ErrClosed）；
//   - 立即唤醒所有仍在队列中等待的未派发任务（返回 ErrClosed）；
//   - 不强制中断已获得 Lease 正在执行的在途请求，待其自然完成后调用 lease.Release() 依然安全无死锁。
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

// releaseLease 在单一临界区内归还池运行数与共享实例 local_reserved，并唤醒所有关联等待池。
func (p *poolState) releaseLease(inst *instanceAccount) {
	p.sched.capMu.Lock()
	if p.running > 0 {
		p.running--
	}

	var wakeOrder []*poolState
	if inst != nil {
		if inst.localReserved > 0 {
			inst.localReserved--
		}
		// 按轮转起点复制订阅池顺序，防止多逻辑池共享同一物理实例时固定顺序造成饿死。
		n := len(inst.pools)
		if n > 0 {
			start := inst.wakeCursor % n
			inst.wakeCursor = (start + 1) % n
			wakeOrder = make([]*poolState, 0, n)
			for i := 0; i < n; i++ {
				wakeOrder = append(wakeOrder, inst.pools[(start+i)%n])
			}
		}
	} else {
		wakeOrder = []*poolState{p}
	}
	p.sched.capMu.Unlock()

	for _, target := range wakeOrder {
		target.signalWake()
	}
}

// tryReserve 在同一不可分割临界区（capMu）内同时校验池运行上限与可派发实例 local_reserved 上限并完成预留。
//
// 只使用 local_reserved 判断实例余量，绝不读取 Worker 远端 active_requests 快照；
// 任意条件不满足时立即返回 nil 且不修改任何计数。
func (p *poolState) tryReserve() *Lease {
	p.sched.capMu.Lock()
	defer p.sched.capMu.Unlock()

	if p.closed || p.running >= p.capacity {
		return nil
	}
	if p.direct {
		p.running++
		return &Lease{pool: p}
	}

	// 本地池在所有可用且有余量的实例中选取 local_reserved 最小者（平局按 rrCursor 轮转）。
	n := len(p.instances)
	if n == 0 {
		return nil
	}
	var chosen *instanceAccount
	chosenIdx := -1
	start := p.rrCursor % n
	for i := 0; i < n; i++ {
		idx := (start + i) % n
		inst := p.instances[idx]
		if !inst.available || inst.localReserved >= inst.capacity {
			continue
		}
		if chosen == nil || inst.localReserved < chosen.localReserved {
			chosen = inst
			chosenIdx = idx
		}
	}
	if chosen == nil {
		return nil
	}

	p.rrCursor = (chosenIdx + 1) % n
	p.running++
	chosen.localReserved++
	return &Lease{
		pool:       p,
		inst:       chosen,
		instanceID: chosen.id,
	}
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
	armEarliestTimer := func(now time.Time) {
		stopTimer()
		if len(p.waiters) == 0 {
			return
		}
		earliest := p.waiters[0].waitDeadline
		for _, w := range p.waiters[1:] {
			if w.waitDeadline.Before(earliest) {
				earliest = w.waitDeadline
			}
		}
		d := earliest.Sub(now)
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
				cmd.resolve(acquireResult{err: ErrClosed})
				p.drainOnClose()
				return
			default:
			}
			now := p.sched.now()
			p.evictInactive(now)
			p.handleSubmit(cmd, now)
			p.dispatchFront(now)
			armEarliestTimer(now)

		case <-p.wakeCh:
			now := p.sched.now()
			p.evictInactive(now)
			p.dispatchFront(now)
			armEarliestTimer(now)

		case <-timerC:
			timerC = nil
			now := p.sched.now()
			p.evictInactive(now)
			p.dispatchFront(now)
			armEarliestTimer(now)
		}
	}
}

func (p *poolState) handleSubmit(cmd *waiter, now time.Time) {
	if cmd.isAbandoned() || cmd.ctx.Err() != nil {
		cmd.resolve(acquireResult{err: classifyContextErr(cmd.ctx, cmd.reqDeadline, now)})
		return
	}
	if !cmd.reqDeadline.IsZero() && !now.Before(cmd.reqDeadline) {
		cmd.resolve(acquireResult{err: ErrRequestTimeout})
		return
	}
	if !p.hasAvailableBackend() {
		cmd.resolve(acquireResult{err: ErrNoAvailableBackend})
		return
	}

	// 严格 FIFO：仅当当前队列无合法等待队首时，才允许新请求尝试直接原子预留派发；
	// 避免后来者抢占刚刚空出的名额而绕过已排队的队首。
	if len(p.waiters) == 0 {
		if lease := p.tryReserve(); lease != nil {
			cmd.resolve(acquireResult{lease: lease})
			return
		}
	}

	// 显式禁用排队（QueueCapacity == 0）：有容量直派，无容量立即拒绝，不进入等待队列。
	if p.queueCap == 0 {
		cmd.resolve(acquireResult{err: ErrCapacityFull})
		return
	}
	if len(p.waiters) >= p.queueCap {
		cmd.resolve(acquireResult{err: ErrQueueFull})
		return
	}

	// 排队等待截止时间取 min(入队时间 + MaxQueueWait, 请求总截止时间)，严禁覆盖总截止时间。
	queueDeadline := now.Add(p.maxQueueWait)
	cmd.waitDeadline = queueDeadline
	cmd.cappedByReq = false
	if !cmd.reqDeadline.IsZero() && !queueDeadline.Before(cmd.reqDeadline) {
		cmd.waitDeadline = cmd.reqDeadline
		cmd.cappedByReq = true
	}
	if !now.Before(cmd.waitDeadline) {
		if cmd.cappedByReq {
			cmd.resolve(acquireResult{err: ErrRequestTimeout})
		} else {
			cmd.resolve(acquireResult{err: ErrQueueTimeout})
		}
		return
	}

	p.waiters = append(p.waiters, cmd)
	p.setQueued(len(p.waiters))
	if p.sched.onEnqueue != nil {
		p.sched.onEnqueue(p.name, len(p.waiters))
	}
}

// evictInactive 清理队列中所有已取消、已放弃或已超过等待截止时间的任务，及时归还队列容量。
func (p *poolState) evictInactive(now time.Time) {
	if len(p.waiters) == 0 {
		return
	}
	kept := p.waiters[:0]
	for _, w := range p.waiters {
		if w.isAbandoned() || w.ctx.Err() != nil {
			w.resolve(acquireResult{err: classifyContextErr(w.ctx, w.reqDeadline, now)})
			continue
		}
		if !w.reqDeadline.IsZero() && !now.Before(w.reqDeadline) {
			w.resolve(acquireResult{err: ErrRequestTimeout})
			continue
		}
		if !now.Before(w.waitDeadline) {
			if w.cappedByReq {
				w.resolve(acquireResult{err: ErrRequestTimeout})
			} else {
				w.resolve(acquireResult{err: ErrQueueTimeout})
			}
			continue
		}
		kept = append(kept, w)
	}
	// 清空尾部引用指针，避免被移除的 waiter 及其 context 滞留在底层数组中。
	for i := len(kept); i < len(p.waiters); i++ {
		p.waiters[i] = nil
	}
	p.waiters = kept
	p.setQueued(len(p.waiters))
}

// dispatchFront 严格按 FIFO 顺序尝试为队首任务原子预留容量；队首无法派发时立即停止，禁止插队。
func (p *poolState) dispatchFront(now time.Time) {
	for len(p.waiters) > 0 {
		head := p.waiters[0]
		if head.isAbandoned() || head.ctx.Err() != nil {
			p.popHead()
			head.resolve(acquireResult{err: classifyContextErr(head.ctx, head.reqDeadline, now)})
			continue
		}
		if !head.reqDeadline.IsZero() && !now.Before(head.reqDeadline) {
			p.popHead()
			head.resolve(acquireResult{err: ErrRequestTimeout})
			continue
		}
		if !now.Before(head.waitDeadline) {
			p.popHead()
			if head.cappedByReq {
				head.resolve(acquireResult{err: ErrRequestTimeout})
			} else {
				head.resolve(acquireResult{err: ErrQueueTimeout})
			}
			continue
		}
		if !p.hasAvailableBackend() {
			p.popHead()
			head.resolve(acquireResult{err: ErrNoAvailableBackend})
			continue
		}

		lease := p.tryReserve()
		if lease == nil {
			// 队首仍受池或实例容量限制：严禁跳过队首派发后续任务。
			return
		}
		p.popHead()
		head.resolve(acquireResult{lease: lease})
	}
}

func (p *poolState) popHead() {
	if len(p.waiters) == 0 {
		return
	}
	copy(p.waiters, p.waiters[1:])
	p.waiters[len(p.waiters)-1] = nil
	p.waiters = p.waiters[:len(p.waiters)-1]
	p.setQueued(len(p.waiters))
}

func (p *poolState) drainOnClose() {
	for i, w := range p.waiters {
		w.resolve(acquireResult{err: ErrClosed})
		p.waiters[i] = nil
	}
	p.waiters = nil
	p.setQueued(0)
}

func checkPreSubmitContext(ctx context.Context, reqDeadline, now time.Time) error {
	if ctx != nil && ctx.Err() != nil {
		return classifyContextErr(ctx, reqDeadline, now)
	}
	if !reqDeadline.IsZero() && !now.Before(reqDeadline) {
		return ErrRequestTimeout
	}
	return nil
}

func classifyContextErr(ctx context.Context, reqDeadline, now time.Time) error {
	if ctx != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ErrRequestTimeout
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return context.Canceled
		}
	}
	if !reqDeadline.IsZero() && !now.Before(reqDeadline) {
		return ErrRequestTimeout
	}
	return context.Canceled
}
