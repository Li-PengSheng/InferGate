// Package workerregistry 管理运行期 Worker 实例的期望集合、连接、健康探测与调度器注册。
//
// 职责与边界：
//   - 只提供一个幂等全量协调入口 Reconcile，输入是稳定实例 ID、gRPC 地址与容量；Kubernetes
//     EndpointSlice 缓存聚合出的期望集合直接调用它，本包不引入任何 Kubernetes 依赖。
//   - 每个实例只创建一个长期复用 ClientConn；调度器仍只维护 local_reserved 与 FIFO，健康探测仍复用
//     workerclient.Prober，本包不重建容量账目或复制健康判定逻辑。
//   - 删除实例时先由调度器原子停止新派发；解析映射与连接保留到最后 Lease 释放、旧探测循环退出，
//     之后才回收并允许同一 ID 的新实例接流。
package workerregistry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/gateway"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"github.com/Li-PengSheng/InferGate/internal/workerclient"
)

// ErrStopped 表示协调器已停止，不再接受协调或启动。
var ErrStopped = errors.New("workerregistry: stopped")

// ErrCloseTimeout 表示 Close 在给定预算内仍未等到旧 Lease 释放，已执行强制连接回收。
var ErrCloseTimeout = errors.New("workerregistry: close timed out")

// Instance 描述一个期望存在的 Worker 实例；ID 为稳定标识，动态发现场景使用 Pod UID。
type Instance struct {
	ID       string
	Addr     string
	Capacity int
}

// Client 是本包拥有的单个 Worker 复用连接能力，生产由 workerclient.Client 经适配器实现。
type Client interface {
	Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
	GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (gateway.GenerateChunkStream, error)
	workerclient.ProbeTarget
	io.Closer
}

// ClientFactory 按目标地址创建一个可复用客户端；测试可注入可控假客户端。
type ClientFactory func(target string) (Client, error)

// Config 装配协调器。Scheduler 与 NewClient 必填，ProberOptions 仅用于复用现有探测参数。
type Config struct {
	Scheduler     *scheduler.Scheduler
	NewClient     ClientFactory
	ProberOptions []workerclient.ProberOption
}

// workerClientAdapter 将 workerclient.Client 的流返回类型适配为 gateway.GenerateChunkStream。
type workerClientAdapter struct {
	*workerclient.Client
}

func (a workerClientAdapter) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (gateway.GenerateChunkStream, error) {
	return a.Client.GenerateStream(ctx, req)
}

// NewWorkerClient 是生产环境的 ClientFactory：每个地址创建一个 workerclient.Client。
func NewWorkerClient(target string) (Client, error) {
	c, err := workerclient.New(target)
	if err != nil {
		return nil, err
	}
	return workerClientAdapter{Client: c}, nil
}

// managedInstance 是某次实例化身（incarnation）的唯一所有者；Client 只由 close 回收一次。
type managedInstance struct {
	id       string
	addr     string
	capacity int
	client   Client

	closeOnce sync.Once
	closeErr  error
}

// close 幂等关闭该实例连接，供退休清理与最终停机共同调用。
func (m *managedInstance) close() error {
	if m == nil || m.client == nil {
		return nil
	}
	m.closeOnce.Do(func() { m.closeErr = m.client.Close() })
	return m.closeErr
}

// Registry 拥有全部动态实例的连接、探测目标与解析映射，并串行执行全量协调。
type Registry struct {
	// reconcileMu 串行化 Reconcile，避免同一期望集合出现并发创建/退休竞争；不用于健康回调与请求解析。
	reconcileMu sync.Mutex

	// mu 保护以下内存映射和生命周期状态；拨号、等待探测退出、关闭连接与调度器调用均在锁外或仅做短内存操作。
	mu        sync.RWMutex
	scheduler *scheduler.Scheduler
	newClient ClientFactory
	prober    *workerclient.Prober

	active   map[string]*managedInstance // 已注册调度器并可能接流
	pending  map[string]*managedInstance // 同 ID 旧实例未排空时的下一化身，尚未注册
	retiring map[string]*managedInstance // 已停止新派发但尚未完成 probe/drain 回收
	resolver map[string]*managedInstance // active + retiring，供 Lease.InstanceID 精确解析

	started bool
	stopped bool
	ctx     context.Context

	cleanupWG sync.WaitGroup
	// forceCh 仅在 Close 预算耗尽时关闭，用于解除退休协程对 probeDone/Lease drain 的阻塞；
	// 它不中断 Prober.Stop 或底层 Client.Close，二者仍须各自及时返回。正常动态摘除不会关闭它。
	forceCh   chan struct{}
	forceOnce sync.Once
	// closeErrs 收集退休时已关闭连接的错误，由 Close 汇总返回。
	closeErrs []error
	closeOnce sync.Once
	closeErr  error
}

var (
	_ gateway.WorkerClientResolver   = (*Registry)(nil)
	_ gateway.InstanceHealthReporter = (*Registry)(nil)
)

// New 创建动态实例协调器；调用方负责在停机时先 Stop、排空或强停 HTTP 后，以有限预算调用 Close(ctx)。
func New(cfg Config) (*Registry, error) {
	if cfg.Scheduler == nil {
		return nil, errors.New("workerregistry: scheduler must not be nil")
	}
	if cfg.NewClient == nil {
		return nil, errors.New("workerregistry: client factory must not be nil")
	}
	r := &Registry{
		scheduler: cfg.Scheduler,
		newClient: cfg.NewClient,
		active:    make(map[string]*managedInstance),
		pending:   make(map[string]*managedInstance),
		retiring:  make(map[string]*managedInstance),
		resolver:  make(map[string]*managedInstance),
		forceCh:   make(chan struct{}),
	}
	// Prober 由本包唯一持有：传入空初始集合，后续实例全部经 AddInstance 动态注册。
	r.prober = workerclient.NewProber(nil, r.onHealth, cfg.ProberOptions...)
	return r, nil
}

// validateDesired 校验期望集合：ID/地址非空、容量合法、ID 唯一；不同 ID 允许共享地址（同 IP 换 UID）。
func validateDesired(desired []Instance) (map[string]Instance, error) {
	out := make(map[string]Instance, len(desired))
	for _, in := range desired {
		if strings.TrimSpace(in.ID) == "" {
			return nil, errors.New("workerregistry: instance id must not be empty")
		}
		if strings.TrimSpace(in.Addr) == "" {
			return nil, fmt.Errorf("workerregistry: instance %q addr must not be empty", in.ID)
		}
		if in.Capacity <= 0 || in.Capacity > math.MaxInt32 {
			return nil, fmt.Errorf("workerregistry: instance %q capacity must be in [1, %d]", in.ID, math.MaxInt32)
		}
		if _, dup := out[in.ID]; dup {
			return nil, fmt.Errorf("workerregistry: duplicate instance id %q", in.ID)
		}
		out[in.ID] = in
	}
	return out, nil
}

// Reconcile 将当前期望实例集合同步到唯一连接/探测/调度账目。
//
// 幂等与顺序：
//   - 相同 ID、地址与容量不重新拨号、不重启探测，也不修改健康、FIFO 队列或 local_reserved；
//   - 删除或换地址的已确认停派先于新连接创建执行，不能因同批新增失败而让旧实例继续接流；
//   - 容量变化只调用调度器 UpdateInstanceCapacity，不更换连接与健康状态；
//   - 新增连接在 Registry 锁外批量创建；任一工厂失败只关闭本批已建客户端，不回滚已确认的删除/停派；
//   - 删除实例在调度器临界区移出可派发集合，连接与解析映射保留到最后一个 Lease 释放和旧探测退出；
//   - 同 ID 的换地址或快速移除再加入进入 pending，旧化身彻底回收前不得注册新化身；
//   - 停机后拒绝任何协调，不重新激活实例。
func (r *Registry) Reconcile(desired []Instance) error {
	if r == nil {
		return ErrStopped
	}
	desiredMap, err := validateDesired(desired)
	if err != nil {
		return err
	}

	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()

	// 阶段 1：先在 Registry 临界区内应用不需要新连接的已确认变更：
	//   - 删除或换地址的 active 立即退休，不等新连接创建成功；
	//   - 不属于期望或配置已变化的 pending 关闭；
	//   - 地址未变仅容量变化的 active 原子更新容量。
	// 这些操作只改内存/调度账目，不拨号、不关闭连接。
	var closeAfter []*managedInstance
	r.mu.Lock()
	if r.stopped || (r.started && r.ctx != nil && r.ctx.Err() != nil) {
		r.mu.Unlock()
		return ErrStopped
	}
	var applyErr error
	for id, active := range r.active {
		want, keep := desiredMap[id]
		if keep && active.addr == want.Addr {
			continue
		}
		if retireErr := r.retireActiveLocked(active); retireErr != nil {
			applyErr = retireErr
			break
		}
	}
	if applyErr == nil {
		for id, pending := range r.pending {
			want, keep := desiredMap[id]
			if keep && pending.addr == want.Addr && pending.capacity == want.Capacity {
				continue
			}
			delete(r.pending, id)
			closeAfter = append(closeAfter, pending)
		}
	}
	if applyErr == nil {
		for _, want := range desired {
			active := r.active[want.ID]
			if active == nil || active.addr != want.Addr || active.capacity == want.Capacity {
				continue
			}
			if capErr := r.scheduler.UpdateInstanceCapacity(want.ID, want.Capacity); capErr != nil {
				applyErr = fmt.Errorf("workerregistry: update capacity for %q: %w", want.ID, capErr)
				break
			}
			active.capacity = want.Capacity
		}
	}
	needClient := make([]Instance, 0, len(desired))
	if applyErr == nil {
		for _, want := range desired {
			if active := r.active[want.ID]; active != nil && active.addr == want.Addr {
				continue
			}
			if pending := r.pending[want.ID]; pending != nil && pending.addr == want.Addr && pending.capacity == want.Capacity {
				continue
			}
			needClient = append(needClient, want)
		}
	}
	r.mu.Unlock()
	closeManagedInstancesList(closeAfter)
	if applyErr != nil {
		return reconcileError(applyErr)
	}

	// 阶段 2：拨号在 Registry 锁外完成；任一新增失败只回滚本批已建连接，不回滚已确认的删除/停派。
	created := make(map[string]*managedInstance, len(needClient))
	for _, want := range needClient {
		client, createErr := r.newClient(want.Addr)
		if createErr != nil {
			closeManagedInstances(created)
			return fmt.Errorf("workerregistry: create client for instance %q at %s: %w", want.ID, want.Addr, createErr)
		}
		created[want.ID] = &managedInstance{id: want.ID, addr: want.Addr, capacity: want.Capacity, client: client}
	}

	// 阶段 3：在 mu 内发布新连接；清理协程可能已在阶段 2 期间完成退休/激活，因此逐项复核当前状态。
	closeAfter = nil
	r.mu.Lock()
	if r.stopped || (r.started && r.ctx != nil && r.ctx.Err() != nil) {
		r.mu.Unlock()
		closeManagedInstances(created)
		return ErrStopped
	}
	for _, want := range desired {
		active := r.active[want.ID]
		if active != nil {
			if active.addr != want.Addr {
				if retireErr := r.retireActiveLocked(active); retireErr != nil {
					applyErr = retireErr
					break
				}
				active = nil
			} else {
				if active.capacity != want.Capacity {
					if capErr := r.scheduler.UpdateInstanceCapacity(want.ID, want.Capacity); capErr != nil {
						applyErr = fmt.Errorf("workerregistry: update capacity for %q: %w", want.ID, capErr)
						break
					}
					active.capacity = want.Capacity
				}
				if redundant := created[want.ID]; redundant != nil {
					delete(created, want.ID)
					closeAfter = append(closeAfter, redundant)
				}
				if stalePending := r.pending[want.ID]; stalePending != nil {
					delete(r.pending, want.ID)
					closeAfter = append(closeAfter, stalePending)
				}
				continue
			}
		}
		pending := r.pending[want.ID]
		if pending != nil && pending.addr == want.Addr && pending.capacity == want.Capacity {
			if redundant := created[want.ID]; redundant != nil {
				delete(created, want.ID)
				closeAfter = append(closeAfter, redundant)
			}
			continue
		}
		if pending != nil {
			delete(r.pending, want.ID)
			closeAfter = append(closeAfter, pending)
		}
		next := created[want.ID]
		if next == nil {
			// 阶段 1 的删除/停派已完成；若之后状态发生未预期变化，保留已有变更并回滚本批新连接。
			applyErr = fmt.Errorf("workerregistry: no client available while reconciling instance %q", want.ID)
			break
		}
		delete(created, want.ID)
		if _, waitingOld := r.retiring[want.ID]; waitingOld {
			r.pending[want.ID] = next
			continue
		}
		if activateErr := r.activateLocked(next); activateErr != nil {
			closeAfter = append(closeAfter, next)
			applyErr = activateErr
			break
		}
	}
	for _, unused := range created {
		closeAfter = append(closeAfter, unused)
	}
	r.mu.Unlock()
	closeManagedInstancesList(closeAfter)
	return reconcileError(applyErr)
}

// reconcileError 将调度器或 Prober 已停机导致的更新失败统一归类为 ErrStopped，便于调用方停止重试。
func reconcileError(err error) error {
	if err != nil && (errors.Is(err, scheduler.ErrClosed) || errors.Is(err, workerclient.ErrProberStopped)) {
		return ErrStopped
	}
	return err
}

// Start 启动已注册实例的探测循环。Start 之前已协调的实例会一并启动；Stop 之后禁止启动。
func (r *Registry) Start(ctx context.Context) error {
	if r == nil {
		return ErrStopped
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return ErrStopped
	}
	if r.started {
		r.mu.Unlock()
		return nil
	}
	r.started = true
	r.ctx = ctx
	r.mu.Unlock()
	// Prober 自己以 lifeMu 串行化 Start/AddInstance/RemoveInstance/Stop；这里先发布 started 后启动，
	// 期间新增的实例要么在 Start 的遍历中启动，要么看到 started=true 后由 AddInstance 立即启动。
	r.prober.Start(ctx)
	return nil
}

// Stop 阻止后续协调和探测结果发布，并取消/等待全部探测循环；不关闭连接，留给排空后的 Close。
func (r *Registry) Stop() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.stopped = true
	r.mu.Unlock()
	r.prober.Stop()
}

// Close 在 ctx 预算内等待旧探测退出与最后一个 Lease 释放，随后回收全部连接。它必须在 HTTP 在途请求
// 开始排空、调度器已关闭新准入之后调用；对仍 active 的实例复用退休路径。正常路径严格等待最后 Lease；
// ctx 耗尽时关闭 forceCh 解除退休协程等待并安全回收连接，返回可识别的 ErrCloseTimeout。
//
// 预算边界：ctx 只约束本层对 probeDone 与 Lease drain 的等待。Prober.Stop 与底层 Client.Close 是
// 同步调用，仍依赖各自及时返回，因此不能把该预算理解为全部底层操作都在 ctx 内完成。
func (r *Registry) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	r.closeOnce.Do(func() {
		r.Stop()
		// 等待可能在 Close 前开始的 Reconcile 完成，确保其临时创建的客户端已经回收或尚未发布。
		r.reconcileMu.Lock()
		r.reconcileMu.Unlock()
		// 与动态删除同一路径：先从调度器停止全部 active 实例的新派发，再等待旧探测停止和最后 Lease 释放。
		r.mu.Lock()
		for _, inst := range r.active {
			if err := r.retireActiveLocked(inst); err != nil {
				r.closeErrs = append(r.closeErrs, err)
			}
		}
		r.mu.Unlock()

		// 退休清理会等待旧探测停止与最后 Lease 释放。正常路径在此严格等待；预算耗尽时通过 forceCh
		// 解除等待，再等待清理协程完成最终关闭，避免遗留永久阻塞的清理协程。forceCh 不影响
		// 后续同步调用的 Client.Close 耗时。
		cleanupDone := make(chan struct{})
		go func() {
			r.cleanupWG.Wait()
			close(cleanupDone)
		}()
		timedOut := false
		select {
		case <-cleanupDone:
		default:
			select {
			case <-cleanupDone:
			case <-ctx.Done():
				timedOut = true
				r.forceOnce.Do(func() { close(r.forceCh) })
				<-cleanupDone
			}
		}

		r.mu.Lock()
		toClose := make([]*managedInstance, 0, len(r.active)+len(r.pending)+len(r.retiring))
		for _, inst := range r.active {
			toClose = append(toClose, inst)
		}
		for _, inst := range r.pending {
			toClose = append(toClose, inst)
		}
		for _, inst := range r.retiring {
			toClose = append(toClose, inst)
		}
		errs := append([]error(nil), r.closeErrs...)
		r.closeErrs = nil
		r.active = make(map[string]*managedInstance)
		r.pending = make(map[string]*managedInstance)
		r.retiring = make(map[string]*managedInstance)
		r.resolver = make(map[string]*managedInstance)
		r.mu.Unlock()

		seen := make(map[*managedInstance]struct{}, len(toClose))
		for _, inst := range toClose {
			if _, ok := seen[inst]; ok {
				continue
			}
			seen[inst] = struct{}{}
			if closeErr := inst.close(); closeErr != nil {
				errs = append(errs, fmt.Errorf("workerregistry: close instance %q: %w", inst.id, closeErr))
			}
		}
		if timedOut {
			errs = append(errs, fmt.Errorf("%w: %v", ErrCloseTimeout, ctx.Err()))
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

// Resolve 按 Lease.InstanceID 精确返回 active 或仍在排空的旧实例客户端；未知 ID 返回 false。
func (r *Registry) Resolve(instanceID string) (gateway.UnaryWorkerClient, gateway.StreamWorkerClient, bool) {
	if r == nil {
		return nil, nil, false
	}
	r.mu.RLock()
	inst := r.resolver[instanceID]
	r.mu.RUnlock()
	if inst == nil || inst.client == nil {
		return nil, nil, false
	}
	return inst.client, inst.client, true
}

// ReportFailure 将推理 RPC 的真实可用性故障交给现有 Prober，由其递增版本并同步通知调度器。
// 只对当前 active 实例生效；退休实例的在途故障不影响其已停止派发的账目。
func (r *Registry) ReportFailure(instanceID string, reason scheduler.UnavailableReason) {
	if r == nil {
		return
	}
	r.mu.RLock()
	active := r.active[instanceID] != nil
	stopped := r.stopped
	r.mu.RUnlock()
	if !active || stopped {
		return
	}
	r.prober.ReportFailure(instanceID, workerclient.HealthReason(reason))
}

// onHealth 在 Registry 读锁内把当前 active 实例的健康结果转发至调度器。
// 读锁与退休/停止/替换写锁串行，确保 Stop 返回后不再发布可用状态，且旧实例不会更新新账目。
func (r *Registry) onHealth(instanceID string, update workerclient.HealthUpdate) {
	r.mu.RLock()
	if r.stopped || (r.started && r.ctx != nil && r.ctx.Err() != nil) || r.active[instanceID] == nil {
		r.mu.RUnlock()
		return
	}
	r.scheduler.UpdateInstanceHealth(instanceID, scheduler.InstanceHealthUpdate{
		Version:          update.Version,
		Available:        update.Available,
		Reason:           scheduler.UnavailableReason(update.Reason),
		StatusValidUntil: update.StatusValidUntil,
		GPUValidUntil:    update.GPUValidUntil,
	})
	r.mu.RUnlock()
}

// activateLocked 在已持有 mu 时将客户端注册进调度器、解析表和探测目标。
func (r *Registry) activateLocked(inst *managedInstance) error {
	if err := r.scheduler.AddInstance(scheduler.InstanceConfig{
		ID:                inst.id,
		Capacity:          inst.capacity,
		Unavailable:       true,
		UnavailableReason: scheduler.UnavailableReasonUnavailable,
	}); err != nil {
		return fmt.Errorf("workerregistry: register instance %q: %w", inst.id, err)
	}
	// 先发布 active/resolver 再启动探测，避免首轮探测回调因找不到 active 而丢失；回调会等待 mu 释放。
	r.active[inst.id] = inst
	r.resolver[inst.id] = inst
	if err := r.prober.AddInstance(inst.id, inst.client); err != nil {
		delete(r.active, inst.id)
		delete(r.resolver, inst.id)
		if drain, removeErr := r.scheduler.RemoveInstance(inst.id); removeErr == nil {
			<-drain
		}
		return fmt.Errorf("workerregistry: start probe for %q: %w", inst.id, err)
	}
	return nil
}

// retireActiveLocked 在已持有 mu 时原子停止新派发并启动后台回收；旧连接/解析继续服务在途 Lease。
func (r *Registry) retireActiveLocked(inst *managedInstance) error {
	drain, err := r.scheduler.RemoveInstance(inst.id)
	if err != nil {
		if !errors.Is(err, scheduler.ErrInstanceNotFound) {
			return fmt.Errorf("workerregistry: unregister instance %q: %w", inst.id, err)
		}
		drain = closedSignal()
	}
	delete(r.active, inst.id)
	probeDone, ok := r.prober.RemoveInstance(inst.id)
	if !ok || probeDone == nil {
		probeDone = closedSignal()
	}
	r.retiring[inst.id] = inst
	r.cleanupWG.Add(1)
	go func() {
		defer r.cleanupWG.Done()
		r.waitForRetirement(probeDone, drain)
		r.finishRetirement(inst)
	}()
	return nil
}

// waitForRetirement 正常等待旧探测退出与最后 Lease 释放；仅在 Close 预算耗尽后由 forceCh 提前解除。
// 提前解除只结束本协程等待，不代表 Prober.Stop 或底层 Client.Close 已经返回。
func (r *Registry) waitForRetirement(probeDone, drain <-chan struct{}) {
	for _, ch := range []<-chan struct{}{probeDone, drain} {
		select {
		case <-ch:
		case <-r.forceCh:
			return
		}
	}
}

// finishRetirement 在旧探测退出且最后 Lease 释放后回收连接并处理同 ID 的 pending 化身。
func (r *Registry) finishRetirement(inst *managedInstance) {
	var closeErr error
	if err := inst.close(); err != nil {
		closeErr = fmt.Errorf("workerregistry: close retired instance %q: %w", inst.id, err)
	}

	var pendingToClose *managedInstance
	r.mu.Lock()
	if closeErr != nil {
		r.closeErrs = append(r.closeErrs, closeErr)
	}
	if cur := r.resolver[inst.id]; cur == inst {
		delete(r.resolver, inst.id)
	}
	if cur := r.retiring[inst.id]; cur == inst {
		delete(r.retiring, inst.id)
	}
	if !r.stopped && !(r.started && r.ctx != nil && r.ctx.Err() != nil) {
		if pending := r.pending[inst.id]; pending != nil {
			if activateErr := r.activateLocked(pending); activateErr != nil {
				delete(r.pending, inst.id)
				pendingToClose = pending
				r.closeErrs = append(r.closeErrs, activateErr)
			} else {
				delete(r.pending, inst.id)
			}
		}
	}
	r.mu.Unlock()
	if pendingToClose != nil {
		_ = pendingToClose.close()
	}
}

func closedSignal() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func closeManagedInstances(insts map[string]*managedInstance) {
	for _, inst := range insts {
		_ = inst.close()
	}
}

func closeManagedInstancesList(insts []*managedInstance) {
	for _, inst := range insts {
		_ = inst.close()
	}
}
