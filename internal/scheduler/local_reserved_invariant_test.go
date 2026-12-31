package scheduler

import (
	"context"
	"testing"
	"time"
)

// TestSchedulerNonDirectPoolRunningMatchesLocalReserved 是 F3 第一轮审查 P1-01 的聚合不变量回归：
// 任一时刻，全部非直连池的 running 之和必须等于全部实例账目的 local_reserved 之和。
// 等式把每条非直连 Lease 在池侧与实例侧各计一次：动态池之间共享实例时只计一次，
// 直连池 Lease 没有实例账目因而排除；实例退休后仍保留在实例账目中，直到最后一条 Lease 释放。
func TestSchedulerNonDirectPoolRunningMatchesLocalReserved(t *testing.T) {
	s := newTestScheduler(t, Config{
		Pools: []PoolConfig{
			{Name: "local-a", Capacity: 4, QueueCapacity: 4, MaxQueueWait: 3 * time.Second, DynamicInstances: true},
			{Name: "local-b", Capacity: 4, QueueCapacity: 4, MaxQueueWait: 3 * time.Second, DynamicInstances: true},
			{Name: "remote", Capacity: 2, QueueCapacity: 0, Direct: true},
		},
	})
	for _, inst := range []InstanceConfig{{ID: "worker-a", Capacity: 2}, {ID: "worker-b", Capacity: 2}} {
		if err := s.AddInstance(inst); err != nil {
			t.Fatalf("AddInstance(%s): %v", inst.ID, err)
		}
	}

	// 在同一个 capMu 临界区读取内部账目，避免用不同瞬间的公开快照拼接出“相等”。
	assertInvariant := func(stage string, want int) {
		t.Helper()
		s.capMu.Lock()
		running := 0
		for _, p := range s.pools {
			if !p.direct {
				running += p.running
			}
		}
		reserved := 0
		for _, inst := range s.instances {
			reserved += inst.localReserved
		}
		s.capMu.Unlock()
		if running != want || reserved != want {
			t.Fatalf("%s: non-direct running=%d, instance local_reserved=%d, want both %d", stage, running, reserved, want)
		}
	}
	deadline := time.Now().Add(time.Hour)
	submit := func(pool string) *Lease {
		t.Helper()
		lease, err := s.Submit(context.Background(), pool, deadline)
		if err != nil {
			t.Fatalf("Submit(%s): %v", pool, err)
		}
		return lease
	}

	assertInvariant("initial", 0)

	// 两个动态池共享全部动态实例；三条 Lease 在两个池与两个实例之间交叉预留。
	leaseA1 := submit("local-a")
	leaseB1 := submit("local-b")
	leaseA2 := submit("local-a")
	assertInvariant("three non-direct leases", 3)

	// 直连池的 running 只受池容量约束，不产生实例 local_reserved，不能计入上述等式。
	leaseRemote := submit("remote")
	if snap, ok := s.PoolSnapshot("remote"); !ok || snap.Running != 1 {
		t.Fatalf("direct pool snapshot = (%+v, %v), want running=1", snap, ok)
	}
	assertInvariant("direct lease excluded", 3)

	// 删除仍有预留的实例，覆盖退休-but-draining：它已不在池的可派发实例列表中，
	// 但实例账目与预留必须保留到最后一个 Lease 释放。
	retiredID := ""
	for _, id := range []string{"worker-a", "worker-b"} {
		if snap, ok := s.InstanceSnapshot(id); ok && snap.LocalReserved > 0 {
			retiredID = id
			break
		}
	}
	if retiredID == "" {
		t.Fatal("no instance holds a local reservation to retire")
	}
	drain, err := s.RemoveInstance(retiredID)
	if err != nil {
		t.Fatalf("RemoveInstance(%s): %v", retiredID, err)
	}
	if snap, ok := s.InstanceSnapshot(retiredID); !ok || snap.Available || snap.LocalReserved == 0 {
		t.Fatalf("retired instance snapshot = (%+v, %v), want unavailable with local_reserved > 0", snap, ok)
	}
	assertInvariant("retired account included", 3)

	leaseA1.Release()
	assertInvariant("after one non-direct release", 2)
	leaseB1.Release()
	leaseA2.Release()
	leaseRemote.Release()
	select {
	case <-drain:
	case <-time.After(time.Second):
		t.Fatalf("drain channel for %s did not close after last lease release", retiredID)
	}
	assertInvariant("all leases released", 0)
	if _, ok := s.InstanceSnapshot(retiredID); ok {
		t.Fatalf("retired instance %s still present after drain", retiredID)
	}
}
