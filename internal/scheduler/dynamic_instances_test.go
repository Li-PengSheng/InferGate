package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"
)

func waitChannelClosed(t *testing.T, ch <-chan struct{}, label string, timeout time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("%s: channel not closed within %v", label, timeout)
	}
}

func TestSchedulerDynamicInstancesScaleWakeAndReuse(t *testing.T) {
	// F1-A01 / A10 / A11：动态池从零实例开始，新增节点经健康更新后接流并唤醒排队等待者；
	// 删除节点立即停止新派发，旧 Lease 释放后实例账目才能回收，同 ID 可再次加入。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched := newTestScheduler(t, Config{
		Now: func() time.Time { return base },
		Pools: []PoolConfig{{
			Name:             "local-chat",
			Capacity:         16,
			QueueCapacity:    4,
			MaxQueueWait:     2 * time.Second,
			DynamicInstances: true,
		}},
	})
	ctx := context.Background()
	deadline := base.Add(time.Hour)

	// 初始零实例：无可用后端快速失败，而不是无限等待。
	if _, err := sched.Submit(ctx, "local-chat", deadline); !errors.Is(err, ErrNoAvailableBackend) {
		t.Fatalf("Submit with zero instances err = %v, want ErrNoAvailableBackend", err)
	}

	// 新增但尚未通过健康确认的实例仍不可派发。
	if err := sched.AddInstance(InstanceConfig{ID: "worker-a", Capacity: 4, Unavailable: true}); err != nil {
		t.Fatalf("AddInstance(worker-a) error = %v", err)
	}
	if _, err := sched.Submit(ctx, "local-chat", deadline); !errors.Is(err, ErrNoAvailableBackend) {
		t.Fatalf("Submit with unhealthy instance err = %v, want ErrNoAvailableBackend", err)
	}
	if !sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{Available: true}) {
		t.Fatal("UpdateInstanceHealth(worker-a, true) returned false")
	}

	leasesA := make([]*Lease, 0, 4)
	for i := 0; i < 4; i++ {
		lease, err := sched.Submit(ctx, "local-chat", deadline)
		if err != nil {
			t.Fatalf("Submit on worker-a #%d error = %v", i+1, err)
		}
		if lease.InstanceID() != "worker-a" {
			t.Fatalf("lease #%d instance = %q, want worker-a", i+1, lease.InstanceID())
		}
		leasesA = append(leasesA, lease)
	}

	queued := submitAsync(sched, ctx, "local-chat", deadline)
	waitPoolQueued(t, sched, "local-chat", 1, time.Second)

	if err := sched.AddInstance(InstanceConfig{ID: "worker-b", Capacity: 4, Unavailable: true}); err != nil {
		t.Fatalf("AddInstance(worker-b) error = %v", err)
	}
	snapB, ok := sched.InstanceSnapshot("worker-b")
	if !ok || snapB.Capacity != 4 || snapB.Available {
		t.Fatalf("worker-b snapshot = (%+v, %v), want capacity 4 unavailable", snapB, ok)
	}
	if !sched.UpdateInstanceHealth("worker-b", InstanceHealthUpdate{Available: true}) {
		t.Fatal("UpdateInstanceHealth(worker-b, true) returned false")
	}
	woken := waitSubmitResult(t, "queued waiter on new worker", queued, time.Second)
	if woken.err != nil || woken.lease == nil || woken.lease.InstanceID() != "worker-b" {
		t.Fatalf("queued waiter result = (%v, %v), want lease on worker-b", woken.lease, woken.err)
	}

	// 删除 worker-b：新请求不得再派发到它，但其在途 Lease 仍保留并在释放后回收账目。
	drainB, err := sched.RemoveInstance("worker-b")
	if err != nil {
		t.Fatalf("RemoveInstance(worker-b) error = %v", err)
	}
	select {
	case <-drainB:
		t.Fatal("worker-b drain channel closed while lease still held")
	default:
	}
	drainAgain, err := sched.RemoveInstance("worker-b")
	if err != nil || drainAgain != drainB {
		t.Fatalf("repeated RemoveInstance(worker-b) = (%v, %v), want same drain channel", drainAgain, err)
	}
	if sched.UpdateInstanceHealth("worker-b", InstanceHealthUpdate{Available: true}) {
		t.Fatal("retired worker-b accepted health update")
	}

	queuedAfterRemove := submitAsync(sched, ctx, "local-chat", deadline)
	waitPoolQueued(t, sched, "local-chat", 1, time.Second)
	if len(leasesA) != 4 {
		t.Fatalf("worker-a lease count = %d, want 4", len(leasesA))
	}

	woken.lease.Release()
	waitChannelClosed(t, drainB, "worker-b drain", time.Second)
	if _, ok := sched.InstanceSnapshot("worker-b"); ok {
		t.Fatal("worker-b account still registered after last lease release")
	}

	// 同 ID 重新加入并恢复可用后，等待中的请求应立即被唤醒并派发。
	if err := sched.AddInstance(InstanceConfig{ID: "worker-b", Capacity: 4}); err != nil {
		t.Fatalf("AddInstance(worker-b) after drain error = %v", err)
	}
	wokenAgain := waitSubmitResult(t, "queued waiter on re-added worker", queuedAfterRemove, time.Second)
	if wokenAgain.err != nil || wokenAgain.lease == nil || wokenAgain.lease.InstanceID() != "worker-b" {
		t.Fatalf("queued waiter after re-add = (%v, %v), want lease on worker-b", wokenAgain.lease, wokenAgain.err)
	}

	wokenAgain.lease.Release()
	for _, lease := range leasesA {
		lease.Release()
	}
}

func TestSchedulerDynamicRemoveStopsDispatchAndReleasesAccountAfterLease(t *testing.T) {
	// F1-A05 / A06 / A07：取得 Lease 但尚未 Resolve 时删除实例，Lease 仍可释放；
	// 删除后立即停止新派发，最后 Lease 释放后才回收实例账目。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched := newTestScheduler(t, Config{
		Now: func() time.Time { return base },
		Pools: []PoolConfig{{
			Name:             "local-chat",
			Capacity:         4,
			QueueCapacity:    0,
			MaxQueueWait:     time.Second,
			DynamicInstances: true,
		}},
	})
	ctx := context.Background()
	deadline := base.Add(time.Hour)

	if err := sched.AddInstance(InstanceConfig{ID: "worker-a", Capacity: 1}); err != nil {
		t.Fatalf("AddInstance(worker-a) error = %v", err)
	}
	lease, err := sched.Submit(ctx, "local-chat", deadline)
	if err != nil {
		t.Fatalf("Submit error = %v", err)
	}

	drain, err := sched.RemoveInstance("worker-a")
	if err != nil {
		t.Fatalf("RemoveInstance(worker-a) error = %v", err)
	}
	snap, ok := sched.InstanceSnapshot("worker-a")
	if !ok || snap.Available || snap.LocalReserved != 1 {
		t.Fatalf("retired worker-a snapshot = (%+v, %v), want available=false local_reserved=1", snap, ok)
	}
	if _, err := sched.Submit(ctx, "local-chat", deadline); !errors.Is(err, ErrNoAvailableBackend) {
		t.Fatalf("Submit after removal err = %v, want ErrNoAvailableBackend", err)
	}
	if sched.UpdateInstanceHealth("worker-a", InstanceHealthUpdate{Available: true}) {
		t.Fatal("retired worker-a accepted health update")
	}

	lease.Release()
	waitChannelClosed(t, drain, "worker-a drain", time.Second)
	if _, ok := sched.InstanceSnapshot("worker-a"); ok {
		t.Fatal("worker-a account still present after last lease release")
	}
}

func TestSchedulerDynamicUpdateCapacityPreservesReservations(t *testing.T) {
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched := newTestScheduler(t, Config{
		Now: func() time.Time { return base },
		Pools: []PoolConfig{{
			Name:             "local-chat",
			Capacity:         4,
			QueueCapacity:    0,
			MaxQueueWait:     time.Second,
			DynamicInstances: true,
		}},
	})
	ctx := context.Background()
	deadline := base.Add(time.Hour)

	if err := sched.AddInstance(InstanceConfig{ID: "worker-a", Capacity: 4}); err != nil {
		t.Fatalf("AddInstance(worker-a) error = %v", err)
	}
	l1, err := sched.Submit(ctx, "local-chat", deadline)
	if err != nil {
		t.Fatalf("Submit 1 error = %v", err)
	}
	l2, err := sched.Submit(ctx, "local-chat", deadline)
	if err != nil {
		t.Fatalf("Submit 2 error = %v", err)
	}

	if err := sched.UpdateInstanceCapacity("worker-a", 1); err != nil {
		t.Fatalf("UpdateInstanceCapacity(worker-a, 1) error = %v", err)
	}
	snap, _ := sched.InstanceSnapshot("worker-a")
	if snap.Capacity != 1 || snap.LocalReserved != 2 {
		t.Fatalf("snapshot after capacity reduction = %+v, want capacity=1 local_reserved=2", snap)
	}
	if _, err := sched.Submit(ctx, "local-chat", deadline); !errors.Is(err, ErrCapacityFull) {
		t.Fatalf("Submit while reserved > capacity err = %v, want ErrCapacityFull", err)
	}

	l1.Release()
	l2.Release()
	l3, err := sched.Submit(ctx, "local-chat", deadline)
	if err != nil {
		t.Fatalf("Submit after reservations released error = %v", err)
	}
	if _, err := sched.Submit(ctx, "local-chat", deadline); !errors.Is(err, ErrCapacityFull) {
		t.Fatalf("Submit at reduced capacity err = %v, want ErrCapacityFull", err)
	}
	if err := sched.UpdateInstanceCapacity("worker-a", 4); err != nil {
		t.Fatalf("UpdateInstanceCapacity(worker-a, 4) error = %v", err)
	}
	l4, err := sched.Submit(ctx, "local-chat", deadline)
	if err != nil {
		t.Fatalf("Submit after capacity increase error = %v", err)
	}
	if err := sched.UpdateInstanceCapacity("worker-a", 0); err == nil {
		t.Fatal("UpdateInstanceCapacity(capacity=0) expected error")
	}
	if err := sched.UpdateInstanceCapacity("missing-worker", 2); !errors.Is(err, ErrInstanceNotFound) {
		t.Fatalf("UpdateInstanceCapacity(missing) err = %v, want ErrInstanceNotFound", err)
	}
	l3.Release()
	l4.Release()
}

func TestSchedulerDynamicAddValidation(t *testing.T) {
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	sched := newTestScheduler(t, Config{
		Now: func() time.Time { return base },
		Pools: []PoolConfig{{
			Name:             "local-chat",
			Capacity:         4,
			QueueCapacity:    0,
			MaxQueueWait:     time.Second,
			DynamicInstances: true,
		}},
	})
	if err := sched.AddInstance(InstanceConfig{ID: "worker-a", Capacity: 1}); err != nil {
		t.Fatalf("AddInstance(worker-a) error = %v", err)
	}
	if err := sched.AddInstance(InstanceConfig{ID: "worker-a", Capacity: 1}); !errors.Is(err, ErrInstanceExists) {
		t.Fatalf("duplicate AddInstance err = %v, want ErrInstanceExists", err)
	}
	if err := sched.AddInstance(InstanceConfig{ID: "", Capacity: 1}); err == nil {
		t.Fatal("AddInstance(empty id) expected error")
	}
	if err := sched.AddInstance(InstanceConfig{ID: "worker-b", Capacity: 0}); err == nil {
		t.Fatal("AddInstance(capacity=0) expected error")
	}

	staticPoolSched := newTestScheduler(t, Config{
		Now:       func() time.Time { return base },
		Instances: []InstanceConfig{{ID: "static-worker", Capacity: 1}},
		Pools: []PoolConfig{{
			Name:          "static-pool",
			Capacity:      1,
			QueueCapacity: 0,
			MaxQueueWait:  time.Second,
			InstanceIDs:   []string{"static-worker"},
		}},
	})
	if err := staticPoolSched.AddInstance(InstanceConfig{ID: "dynamic-worker", Capacity: 1}); err == nil {
		t.Fatal("AddInstance on scheduler without dynamic pool expected error")
	}

	if err := sched.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := sched.AddInstance(InstanceConfig{ID: "worker-c", Capacity: 1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("AddInstance after Close err = %v, want ErrClosed", err)
	}
}
