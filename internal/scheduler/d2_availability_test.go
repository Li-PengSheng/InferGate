package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSchedulerD2LeastLocalReservedAndRoundRobin(t *testing.T) {
	// D2-T05 & D2-T06：验证最少 local_reserved 选点与平局轮转，且严格在单一临界区原子预留。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched, err := New(Config{
		Now: func() time.Time { return base },
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 3},
			{ID: "worker-b", Capacity: 3},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      6,
				QueueCapacity: 4,
				MaxQueueWait:  time.Second,
				InstanceIDs:   []string{"worker-a", "worker-b"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	// 初始均为空闲（0 == 0），按 rrCursor 轮转依次选中 worker-a、worker-b。
	l1, err := sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit 1 error = %v", err)
	}
	l2, err := sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit 2 error = %v", err)
	}
	if l1.InstanceID() != "worker-a" || l2.InstanceID() != "worker-b" {
		t.Fatalf("tie-breaking round-robin = (%q, %q), want (worker-a, worker-b)", l1.InstanceID(), l2.InstanceID())
	}

	// 释放 worker-a 后，worker-a local_reserved=0 < worker-b local_reserved=1，下一次必须选中 worker-a。
	l1.Release()
	l3, err := sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit 3 error = %v", err)
	}
	if l3.InstanceID() != "worker-a" {
		t.Fatalf("least local_reserved selected %q, want worker-a", l3.InstanceID())
	}
	l2.Release()
	l3.Release()
}

func TestSchedulerD2AvailabilityTransitionsWakeAndDrainQueue(t *testing.T) {
	// D2-T09 / D2-T10 / D2-T17：
	//   1. 初始双节点不可用 -> 快速失败，不进入队列，且保留结构化原因（GPU_GUARD / GPU_STALE / 混合回退 worker_unavailable）；
	//   2. 节点 A 恢复可用 -> 立即接流，占满后新请求进入 FIFO 排队；
	//   3. 排队期间节点 B 恢复 -> 立即唤醒队首并分配给节点 B；
	//   4. 所有节点全部下线 -> 仍在排队的请求立即返回 ErrNoAvailableBackend，绝不干等到 queue_timeout；
	//   5. 节点标记不可用不销毁在途 Lease 或重置 local_reserved；停机后 UpdateInstanceHealth(Available: true) 不得重新开放。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched, err := New(Config{
		Now: func() time.Time { return base },
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 1, Unavailable: true, UnavailableReason: UnavailableReasonGPUGuard},
			{ID: "worker-b", Capacity: 1, Unavailable: true, UnavailableReason: UnavailableReasonGPUGuard},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      2,
				QueueCapacity: 4,
				MaxQueueWait:  10 * time.Second,
				InstanceIDs:   []string{"worker-a", "worker-b"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	// 全部 GPU_GUARD 时保留精确原因，同时满足 errors.Is(err, ErrNoAvailableBackend)。
	_, err = sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if !errors.Is(err, ErrNoAvailableBackend) {
		t.Fatalf("expected ErrNoAvailableBackend, got %v", err)
	}
	var unavailErr *BackendUnavailableError
	if !errors.As(err, &unavailErr) || unavailErr.Reason != UnavailableReasonGPUGuard {
		t.Fatalf("expected BackendUnavailableError(GPU_GUARD), got %v", err)
	}

	// 混合故障（worker-a GPU_GUARD + worker-b worker_unavailable）回退为 worker_unavailable。
	sched.UpdateInstanceHealth("worker-b", InstanceHealthUpdate{Available: false, Reason: UnavailableReasonUnavailable})
	_, err = sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if !errors.As(err, &unavailErr) || unavailErr.Reason != UnavailableReasonUnavailable {
		t.Fatalf("expected mixed fault to map to worker_unavailable, got %v", err)
	}

	// 恢复 worker-a 并占满其容量 1。
	if !sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{Available: true}) {
		t.Fatal("UpdateInstanceHealth(worker-a, true) returned false")
	}
	leaseA, err := sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit on worker-a error = %v", err)
	}
	if leaseA.InstanceID() != "worker-a" {
		t.Fatalf("leaseA instance = %q, want worker-a", leaseA.InstanceID())
	}

	// 提交 waiter1 进入 FIFO 排队。
	w1Ch := make(chan acquireResult, 1)
	go func() {
		l, e := sched.Submit(context.Background(), "local-chat", base.Add(15*time.Second))
		w1Ch <- acquireResult{lease: l, err: e}
	}()
	waitUntilPoolQueued(t, sched, "local-chat", 1)

	// 恢复 worker-b -> 立即唤醒 waiter1 并分配给 worker-b。
	sched.UpdateInstanceHealth("worker-b", InstanceHealthUpdate{Available: true})
	select {
	case res := <-w1Ch:
		if res.err != nil || res.lease == nil || res.lease.InstanceID() != "worker-b" {
			t.Fatalf("waiter1 = (%v, %v), want lease on worker-b", res.lease, res.err)
		}
		defer res.lease.Release()
	case <-time.After(time.Second):
		t.Fatal("waiter1 did not wake after worker-b recovered")
	}

	// 此时 worker-a(1/1) 与 worker-b(1/1) 均繁忙；再提交 waiter2 进入排队。
	w2Ch := make(chan acquireResult, 1)
	go func() {
		l, e := sched.Submit(context.Background(), "local-chat", base.Add(15*time.Second))
		w2Ch <- acquireResult{lease: l, err: e}
	}()
	waitUntilPoolQueued(t, sched, "local-chat", 1)

	// 两个节点先后标记不可用（全部不可用）-> waiter2 必须立即结束并返回 ErrNoAvailableBackend，不干等 10s queue_timeout。
	sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{Available: false, Reason: UnavailableReasonGPUStale})
	sched.UpdateInstanceHealth("worker-b", InstanceHealthUpdate{Available: false, Reason: UnavailableReasonGPUStale})

	// 在途 Lease 的 local_reserved 绝不能被清零。
	snapA, _ := sched.InstanceSnapshot("worker-a")
	if snapA.LocalReserved != 1 || snapA.Available {
		t.Fatalf("worker-a snapshot = %+v, want LocalReserved=1 Available=false", snapA)
	}

	select {
	case res := <-w2Ch:
		if !errors.Is(res.err, ErrNoAvailableBackend) {
			t.Fatalf("waiter2 err = %v, want ErrNoAvailableBackend", res.err)
		}
		if !errors.As(res.err, &unavailErr) || unavailErr.Reason != UnavailableReasonGPUStale {
			t.Fatalf("waiter2 reason = %v, want GPUStale", res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter2 blocked instead of fast-failing when all backends became unavailable")
	}

	// 停机后探测恢复不得重新开放实例。
	if err := sched.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{Available: true}) {
		t.Fatal("UpdateInstanceHealth(true) must not reopen instance after Close()")
	}
	snapA, _ = sched.InstanceSnapshot("worker-a")
	if snapA.Available {
		t.Fatalf("worker-a unexpectedly reopened after Close(): %+v", snapA)
	}

	// 停机后在途 Lease 仍可安全归还且 local_reserved 归零。
	leaseA.Release()
	snapA, _ = sched.InstanceSnapshot("worker-a")
	if snapA.LocalReserved != 0 {
		t.Fatalf("worker-a LocalReserved after Release = %d, want 0", snapA.LocalReserved)
	}
}

func TestSchedulerD2LocalReservedOnlyNotBlockedByStaleRemoteSnapshot(t *testing.T) {
	// D2-T14 回归：容量 4，模拟远端旧快照仍显示 active_requests=4，但本地 4 个 Lease 已释放（local_reserved=0）。
	// 保持状态未刷新，下一请求必须在下一次探测前立即取得预留。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched, err := New(Config{
		Now: func() time.Time { return base },
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 4},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      4,
				QueueCapacity: 0,
				InstanceIDs:   []string{"worker-a"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	leases := make([]*Lease, 0, 4)
	for i := 0; i < 4; i++ {
		l, err := sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
		if err != nil {
			t.Fatalf("Submit %d error = %v", i, err)
		}
		leases = append(leases, l)
	}
	for _, l := range leases {
		l.Release()
	}

	// 未调用任何远端状态刷新，立即申请新 Lease 必须成功。
	next, err := sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit after local release failed: %v", err)
	}
	if next.InstanceID() != "worker-a" {
		t.Fatalf("next lease instance = %q, want worker-a", next.InstanceID())
	}
	next.Release()
}

func waitUntilPoolQueued(t *testing.T, sched *Scheduler, poolName string, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		snap, ok := sched.PoolSnapshot(poolName)
		if ok && snap.Queued == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	snap, _ := sched.PoolSnapshot(poolName)
	t.Fatalf("pool %q queued=%d, want %d", poolName, snap.Queued, want)
}

func TestSchedulerP1_01RejectsOutOfOrderStaleHealthVersion(t *testing.T) {
	// P1-01：模拟探测成功（version=2）解锁后延迟到达，而推理故障 ReportFailure（version=3）先到达 Scheduler。
	// Scheduler 必须在 capMu 内拒绝旧版本（version=2），绝不重新开放故障实例。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched, err := New(Config{
		Now: func() time.Time { return base },
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 2, Unavailable: true},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      2,
				QueueCapacity: 2,
				MaxQueueWait:  time.Second,
				InstanceIDs:   []string{"worker-a"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	// ReportFailure(version=3) 先到达。
	if !sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:   3,
		Available: false,
		Reason:    UnavailableReasonUnavailable,
	}) {
		t.Fatal("expected version=3 failure update to be accepted")
	}

	// 迟到的探测成功(version=2) 必须被拒绝。
	if sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:          2,
		Available:        true,
		StatusValidUntil: base.Add(5 * time.Second),
	}) {
		t.Fatal("stale version=2 update must be rejected after version=3")
	}
	if snap, _ := sched.InstanceSnapshot("worker-a"); snap.Available {
		t.Fatal("worker-a must remain unavailable after stale version=2 rejected")
	}

	// 新版本(version=4) 恢复正常接流。
	if !sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:          4,
		Available:        true,
		StatusValidUntil: base.Add(5 * time.Second),
	}) {
		t.Fatal("expected version=4 update to be accepted")
	}
	if snap, _ := sched.InstanceSnapshot("worker-a"); !snap.Available {
		t.Fatal("worker-a should become available on version=4")
	}
}

func TestSchedulerP1_02SnapshotExpiryBlocksDirectAndQueuedDispatch(t *testing.T) {
	// P1-02：可控时钟验证普通状态与 GPU 样本独立过期，均在 Scheduler 派发临界区生效，不依赖下一次探测。
	//   1. 普通状态剩余有效期 100ms -> 未到期前可取得 Lease -> 推进时钟 101ms -> 直接拒绝 worker_unavailable；
	//   2. 状态剩余 4s、GPU 样本剩余 100ms -> 推进时钟 101ms -> 直接拒绝 gpu_stale；
	//   3. 排队中实例快照过期 -> 复用池定时器在到期时立即结束排队任务并返回 gpu_stale，不干等到 queue_timeout。
	var clockMu sync.Mutex
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	sched, err := New(Config{
		Now: getNow,
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 1, Unavailable: true},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  10 * time.Second,
				InstanceIDs:   []string{"worker-a"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	// 1. 普通状态剩余 100ms 有效期。
	sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:          1,
		Available:        true,
		StatusValidUntil: getNow().Add(100 * time.Millisecond),
	})
	l1, err := sched.Submit(context.Background(), "local-chat", getNow().Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit before status expiry error = %v", err)
	}
	l1.Release()

	// 推进时钟越过 100ms 有效期且不执行下一次探测 -> 不得取得 Lease。
	advance(101 * time.Millisecond)
	_, err = sched.Submit(context.Background(), "local-chat", getNow().Add(5*time.Second))
	var unavailErr *BackendUnavailableError
	if !errors.Is(err, ErrNoAvailableBackend) || !errors.As(err, &unavailErr) || unavailErr.Reason != UnavailableReasonUnavailable {
		t.Fatalf("Submit after status expiry = %v, want BackendUnavailableError(worker_unavailable)", err)
	}

	// 2. 状态有效 4s，但 GPU 样本仅剩余 100ms -> 推进 101ms 后保留 gpu_stale 语义。
	sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:          2,
		Available:        true,
		StatusValidUntil: getNow().Add(4 * time.Second),
		GPUValidUntil:    getNow().Add(100 * time.Millisecond),
	})
	l2, err := sched.Submit(context.Background(), "local-chat", getNow().Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit before GPU expiry error = %v", err)
	}
	l2.Release()

	advance(101 * time.Millisecond)
	_, err = sched.Submit(context.Background(), "local-chat", getNow().Add(5*time.Second))
	if !errors.Is(err, ErrNoAvailableBackend) || !errors.As(err, &unavailErr) || unavailErr.Reason != UnavailableReasonGPUStale {
		t.Fatalf("Submit after GPU expiry = %v, want BackendUnavailableError(gpu_stale)", err)
	}

	// 3. 排队期间最后健康实例的 GPU 样本到期（使用真实时钟短窗口 60ms 验证池级定时器自动唤醒排空）。
	realSched, err := New(Config{
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 1, Unavailable: true},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  10 * time.Second,
				InstanceIDs:   []string{"worker-a"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New(real) error = %v", err)
	}
	defer func() { _ = realSched.Close() }()

	realNow := time.Now()
	realSched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:          1,
		Available:        true,
		StatusValidUntil: realNow.Add(4 * time.Second),
		GPUValidUntil:    realNow.Add(60 * time.Millisecond),
	})
	activeLease, err := realSched.Submit(context.Background(), "local-chat", realNow.Add(5*time.Second))
	if err != nil {
		t.Fatalf("Submit activeLease error = %v", err)
	}
	defer activeLease.Release()

	queuedCh := make(chan acquireResult, 1)
	go func() {
		l, e := realSched.Submit(context.Background(), "local-chat", time.Now().Add(15*time.Second))
		queuedCh <- acquireResult{lease: l, err: e}
	}()
	waitUntilPoolQueued(t, realSched, "local-chat", 1)

	select {
	case res := <-queuedCh:
		if !errors.Is(res.err, ErrNoAvailableBackend) || !errors.As(res.err, &unavailErr) || unavailErr.Reason != UnavailableReasonGPUStale {
			t.Fatalf("queued waiter after GPU expiry = (%v, %v), want gpu_stale", res.lease, res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("queued waiter did not wake promptly on GPU snapshot expiry (waited toward 10s queue_timeout)")
	}
}

func TestSchedulerD2_02NextAllUnavailableDeadlineReturnsNowWhenAllExpired(t *testing.T) {
	// D2-02 补充回归：验证 dispatchFront 与 armTimer 之间最后健康实例恰好过期时，
	// nextAllUnavailableDeadline 返回当前时间 now（而非零值），确保复用池级 timer 立即重新检查并排空队列，
	// 同时保持 direct 远程池与无截止时间健康实例返回零值的语义。
	var clockMu sync.Mutex
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	sched, err := New(Config{
		Now: getNow,
		Instances: []InstanceConfig{
			{ID: "worker-a", Capacity: 1, Unavailable: true},
			{ID: "worker-b", Capacity: 1, Unavailable: true},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      2,
				QueueCapacity: 2,
				MaxQueueWait:  10 * time.Second,
				InstanceIDs:   []string{"worker-a", "worker-b"},
			},
			{
				Name:          "remote-chat",
				Capacity:      2,
				QueueCapacity: 2,
				MaxQueueWait:  10 * time.Second,
				Direct:        true,
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	localPool := sched.pools["local-chat"]
	remotePool := sched.pools["remote-chat"]

	// 1. direct 远程池始终返回零值。
	if got := remotePool.nextAllUnavailableDeadline(); !got.IsZero() {
		t.Fatalf("direct pool nextAllUnavailableDeadline = %v, want zero", got)
	}

	// 2. 存在无截止时间健康实例时返回零值。
	sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{Version: 1, Available: true})
	if got := localPool.nextAllUnavailableDeadline(); !got.IsZero() {
		t.Fatalf("unbounded healthy instance nextAllUnavailableDeadline = %v, want zero", got)
	}

	// 3. 仅有有限有效期实例时：未过期返回 validUntil+1ms；推进时钟越过 validUntil 后必须返回当前时间 now（非零值）。
	exp := getNow().Add(100 * time.Millisecond)
	sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{
		Version:          2,
		Available:        true,
		StatusValidUntil: exp,
	})
	if got, want := localPool.nextAllUnavailableDeadline(), exp.Add(time.Millisecond); !got.Equal(want) {
		t.Fatalf("before expiry nextAllUnavailableDeadline = %v, want %v", got, want)
	}

	advance(101 * time.Millisecond)
	gotAfter := localPool.nextAllUnavailableDeadline()
	if gotAfter.IsZero() || !gotAfter.Equal(getNow()) {
		t.Fatalf("after all instances expired nextAllUnavailableDeadline = %v, want now (%v)", gotAfter, getNow())
	}
}

func TestSchedulerSubmitWithStatsDirectVsQueuedOutcomes(t *testing.T) {
	// D3-T06 / D3-T07：直接派发 Queued==false 且不计排队耗时；实际入队成功、排队超时与取消各精确记录一次。
	var clockMu sync.Mutex
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	sched, err := New(Config{
		Now: getNow,
		Instances: []InstanceConfig{
			{ID: "w1", Capacity: 1},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  500 * time.Millisecond,
				InstanceIDs:   []string{"w1"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	// 1. 直接派发：Queued 必须为 false，WaitDuration == 0。
	l1, st1, err := sched.SubmitWithStats(context.Background(), "local-chat", getNow().Add(5*time.Second))
	if err != nil {
		t.Fatalf("direct SubmitWithStats error = %v", err)
	}
	if st1.Queued || st1.WaitDuration != 0 {
		t.Fatalf("direct dispatch WaitStats = %+v, want {Queued:false, WaitDuration:0}", st1)
	}

	// 2. 实际入队后被唤醒派发：Queued == true，WaitDuration == 120ms。
	type resWithStats struct {
		lease *Lease
		stats WaitStats
		err   error
	}
	wCh := make(chan resWithStats, 1)
	go func() {
		l, st, e := sched.SubmitWithStats(context.Background(), "local-chat", getNow().Add(5*time.Second))
		wCh <- resWithStats{lease: l, stats: st, err: e}
	}()
	waitUntilPoolQueued(t, sched, "local-chat", 1)

	advance(120 * time.Millisecond)
	l1.Release()

	select {
	case r := <-wCh:
		if r.err != nil || r.lease == nil {
			t.Fatalf("queued dispatch failed: %v", r.err)
		}
		if !r.stats.Queued || r.stats.WaitDuration != 120*time.Millisecond {
			t.Fatalf("queued dispatch stats = %+v, want {Queued:true, WaitDuration:120ms}", r.stats)
		}
		defer r.lease.Release()
	case <-time.After(time.Second):
		t.Fatal("queued waiter did not receive lease")
	}

	// 3. 排队期间取消：Queued == true，WaitDuration == 80ms。
	cancelCtx, cancel := context.WithCancel(context.Background())
	cCh := make(chan resWithStats, 1)
	go func() {
		l, st, e := sched.SubmitWithStats(cancelCtx, "local-chat", getNow().Add(5*time.Second))
		cCh <- resWithStats{lease: l, stats: st, err: e}
	}()
	waitUntilPoolQueued(t, sched, "local-chat", 1)
	advance(80 * time.Millisecond)
	cancel()

	select {
	case r := <-cCh:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("canceled queued err = %v, want context.Canceled", r.err)
		}
		if !r.stats.Queued || r.stats.WaitDuration != 80*time.Millisecond {
			t.Fatalf("canceled queued stats = %+v, want {Queued:true, WaitDuration:80ms}", r.stats)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled queued waiter did not exit")
	}
}
