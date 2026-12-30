package scheduler

import (
	"context"
	"errors"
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
	//   5. 节点标记不可用不销毁在途 Lease 或重置 local_reserved；停机后 SetInstanceAvailable(true) 不得重新开放。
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
	sched.SetInstanceAvailable("worker-b", false, UnavailableReasonUnavailable)
	_, err = sched.Submit(context.Background(), "local-chat", base.Add(5*time.Second))
	if !errors.As(err, &unavailErr) || unavailErr.Reason != UnavailableReasonUnavailable {
		t.Fatalf("expected mixed fault to map to worker_unavailable, got %v", err)
	}

	// 恢复 worker-a 并占满其容量 1。
	if !sched.SetInstanceAvailable("worker-a", true, UnavailableReasonNone) {
		t.Fatal("SetInstanceAvailable(worker-a, true) returned false")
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
	sched.SetInstanceAvailable("worker-b", true, UnavailableReasonNone)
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
	sched.SetInstanceAvailable("worker-a", false, UnavailableReasonGPUStale)
	sched.SetInstanceAvailable("worker-b", false, UnavailableReasonGPUStale)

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
	if sched.SetInstanceAvailable("worker-a", true, UnavailableReasonNone) {
		t.Fatal("SetInstanceAvailable(true) must not reopen instance after Close()")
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
