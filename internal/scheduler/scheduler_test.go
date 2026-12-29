package scheduler

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitPoolQueued(t *testing.T, s *Scheduler, pool string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snap, ok := s.PoolSnapshot(pool)
		if ok && snap.Queued == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pool %q Queued = %d (ok=%v), want %d within %v", pool, snap.Queued, ok, want, timeout)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func waitPoolIdle(t *testing.T, s *Scheduler, pool string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		snap, ok := s.PoolSnapshot(pool)
		if ok && snap.Running == 0 && snap.Queued == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pool %q not idle within %v: %+v", pool, timeout, snap)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

type submitResult struct {
	lease *Lease
	err   error
}

func waitSubmitResult(t *testing.T, label string, ch <-chan submitResult, timeout time.Duration) submitResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(timeout):
		t.Fatalf("%s: timed out after %v waiting for submit result", label, timeout)
		return submitResult{}
	}
}

// TestLocalReservationNeverExceedsCapacity 是 ROADMAP 指定的 C1-T01 回归测试：
// 并发派发期间单个推理实例的 local_reserved 峰值与实际并行持有的 Lease 峰值严禁超过实例硬上限，
// 且全部请求完成后池与实例账目严格归零。
func TestLocalReservationNeverExceedsCapacity(t *testing.T) {
	const (
		instCap  = 4
		queueCap = 64
		totalReq = 48
	)

	s, err := New(Config{
		Instances: []InstanceConfig{
			{ID: "worker-1", Capacity: instCap},
		},
		Pools: []PoolConfig{
			{
				Name:          "local-chat",
				Capacity:      instCap,
				QueueCapacity: queueCap,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"worker-1"},
			},
		},
	})
	if err != nil {
		t.Fatalf("New scheduler: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	var (
		activeNow atomic.Int32
		peak      atomic.Int32
		completed atomic.Int32
		firstWave sync.WaitGroup
		releaseW1 = make(chan struct{})
	)
	firstWave.Add(instCap)
	var w1Entered atomic.Int32

	start := make(chan struct{})
	errCh := make(chan error, totalReq)
	var wg sync.WaitGroup

	for i := 0; i < totalReq; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			lease, sErr := s.Submit(ctx, "local-chat", time.Now().Add(5*time.Second))
			if sErr != nil {
				errCh <- sErr
				return
			}
			cur := activeNow.Add(1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			if snap, ok := s.InstanceSnapshot("worker-1"); !ok || snap.LocalReserved > instCap {
				errCh <- errors.New("instance local_reserved exceeded capacity")
			}

			// 固定首批 4 个请求同时在途，迫使剩余请求真实进入有界队列与唤醒竞争。
			if w1Entered.Add(1) <= instCap {
				firstWave.Done()
				<-releaseW1
			}

			activeNow.Add(-1)
			lease.Release()
			completed.Add(1)
		}()
	}

	close(start)
	firstWave.Wait()

	// 确认满载瞬间实例预留与池运行数严格等于上限，且绝不超卖。
	instSnap, ok := s.InstanceSnapshot("worker-1")
	if !ok || instSnap.LocalReserved != instCap {
		close(releaseW1)
		wg.Wait()
		t.Fatalf("saturated InstanceSnapshot = (%+v, %v), want LocalReserved=%d", instSnap, ok, instCap)
	}
	close(releaseW1)
	wg.Wait()
	close(errCh)

	for e := range errCh {
		t.Fatalf("unexpected concurrent submit error: %v", e)
	}
	if completed.Load() != totalReq {
		t.Fatalf("completed = %d, want %d", completed.Load(), totalReq)
	}
	if peak.Load() > instCap || peak.Load() < instCap {
		t.Fatalf("peak concurrent leases = %d, want exactly %d", peak.Load(), instCap)
	}

	waitPoolIdle(t, s, "local-chat", 2*time.Second)
	instSnap, _ = s.InstanceSnapshot("worker-1")
	if instSnap.LocalReserved != 0 {
		t.Fatalf("final InstanceSnapshot.LocalReserved = %d, want 0", instSnap.LocalReserved)
	}
}

func TestC1PoolAndInstanceCapacityBounds(t *testing.T) {
	t.Run("C1-T02 池容量小于实例容量时池上限生效", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 4}},
			Pools: []PoolConfig{{
				Name:          "pool-small",
				Capacity:      2,
				QueueCapacity: 2,
				MaxQueueWait:  3 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		ctx := context.Background()
		l1, err := s.Submit(ctx, "pool-small", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}
		defer l1.Release()
		l2, err := s.Submit(ctx, "pool-small", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 2: %v", err)
		}
		defer l2.Release()

		ch3 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "pool-small", time.Now().Add(3*time.Second))
			ch3 <- submitResult{lease: l, err: e}
		}()

		waitPoolQueued(t, s, "pool-small", 1, 2*time.Second)
		pSnap, _ := s.PoolSnapshot("pool-small")
		iSnap, _ := s.InstanceSnapshot("w1")
		if pSnap.Running != 2 || iSnap.LocalReserved != 2 {
			t.Fatalf("snapshots = (pool=%+v, inst=%+v), want running=2 reserved=2", pSnap, iSnap)
		}

		l1.Release()
		r3 := waitSubmitResult(t, "c1-t02-req3", ch3, 2*time.Second)
		if r3.err != nil {
			t.Fatalf("req3 err: %v", r3.err)
		}
		r3.lease.Release()
		l2.Release()
		waitPoolIdle(t, s, "pool-small", 2*time.Second)
	})

	t.Run("C1-T03 池容量大于实例容量时实例上限生效", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 2}},
			Pools: []PoolConfig{{
				Name:          "pool-large",
				Capacity:      4,
				QueueCapacity: 2,
				MaxQueueWait:  3 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		ctx := context.Background()
		l1, err := s.Submit(ctx, "pool-large", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}
		defer l1.Release()
		l2, err := s.Submit(ctx, "pool-large", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 2: %v", err)
		}
		defer l2.Release()

		ch3 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "pool-large", time.Now().Add(3*time.Second))
			ch3 <- submitResult{lease: l, err: e}
		}()

		waitPoolQueued(t, s, "pool-large", 1, 2*time.Second)
		iSnap, _ := s.InstanceSnapshot("w1")
		if iSnap.LocalReserved != 2 {
			t.Fatalf("LocalReserved = %d, want 2", iSnap.LocalReserved)
		}

		l1.Release()
		r3 := waitSubmitResult(t, "c1-t03-req3", ch3, 2*time.Second)
		if r3.err != nil {
			t.Fatalf("req3 err: %v", r3.err)
		}
		r3.lease.Release()
		l2.Release()
		waitPoolIdle(t, s, "pool-large", 2*time.Second)
	})
}

func TestC1SharedInstanceAcrossTwoPoolsNoOversellAndCrossPoolWakeup(t *testing.T) {
	// C1-T04：两个逻辑模型池共享同一个物理推理实例：
	//   1. 合计 local_reserved 绝不超过实例容量；
	//   2. 池 A 释放共享实例后，立即跨池唤醒正在等待的池 B 队首任务，绝不丢失唤醒。
	t.Run("池 A 释放后立即跨池唤醒池 B 等待队首", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "shared-w1", Capacity: 1}},
			Pools: []PoolConfig{
				{Name: "pool-a", Capacity: 2, QueueCapacity: 2, MaxQueueWait: 3 * time.Second, InstanceIDs: []string{"shared-w1"}},
				{Name: "pool-b", Capacity: 2, QueueCapacity: 2, MaxQueueWait: 3 * time.Second, InstanceIDs: []string{"shared-w1"}},
			},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		ctx := context.Background()
		leaseA, err := s.Submit(ctx, "pool-a", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("pool-a submit: %v", err)
		}
		if leaseA.InstanceID() != "shared-w1" {
			t.Fatalf("leaseA instance = %q, want shared-w1", leaseA.InstanceID())
		}

		// 池 B 申请共享实例：因实例已满（1/1），必须进入池 B 等待队列。
		chB := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "pool-b", time.Now().Add(3*time.Second))
			chB <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "pool-b", 1, 2*time.Second)

		// 池 A 释放后，池 B 必须在极短时间内立即被跨池唤醒获得容量。
		releasedAt := time.Now()
		leaseA.Release()

		resB := waitSubmitResult(t, "cross-pool-wake-b", chB, 2*time.Second)
		if resB.err != nil {
			t.Fatalf("pool-b submit failed after pool-a release: %v", resB.err)
		}
		if elapsed := time.Since(releasedAt); elapsed > 500*time.Millisecond {
			resB.lease.Release()
			t.Fatalf("cross-pool wakeup took %v, expected immediate wakeup", elapsed)
		}
		if resB.lease.InstanceID() != "shared-w1" {
			resB.lease.Release()
			t.Fatalf("resB instance = %q, want shared-w1", resB.lease.InstanceID())
		}

		snapA, _ := s.PoolSnapshot("pool-a")
		snapB, _ := s.PoolSnapshot("pool-b")
		snapI, _ := s.InstanceSnapshot("shared-w1")
		if snapA.Running != 0 || snapB.Running != 1 || snapI.LocalReserved != 1 {
			resB.lease.Release()
			t.Fatalf("snapshots after transfer = (a=%+v b=%+v inst=%+v)", snapA, snapB, snapI)
		}

		resB.lease.Release()
		waitPoolIdle(t, s, "pool-a", 2*time.Second)
		waitPoolIdle(t, s, "pool-b", 2*time.Second)
		if snapI, _ = s.InstanceSnapshot("shared-w1"); snapI.LocalReserved != 0 {
			t.Fatalf("final shared LocalReserved = %d, want 0", snapI.LocalReserved)
		}
	})

	t.Run("双池并发争抢共享实例合计峰值绝不超卖", func(t *testing.T) {
		const instCap = 2
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "shared-w2", Capacity: instCap}},
			Pools: []PoolConfig{
				{Name: "pool-a", Capacity: 4, QueueCapacity: 32, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"shared-w2"}},
				{Name: "pool-b", Capacity: 4, QueueCapacity: 32, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"shared-w2"}},
			},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		var (
			active atomic.Int32
			peak   atomic.Int32
			wg     sync.WaitGroup
		)
		errCh := make(chan error, 32)
		start := make(chan struct{})
		for i := 0; i < 32; i++ {
			pool := "pool-a"
			if i%2 == 1 {
				pool = "pool-b"
			}
			wg.Add(1)
			go func(p string) {
				defer wg.Done()
				<-start
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				lease, e := s.Submit(ctx, p, time.Now().Add(5*time.Second))
				if e != nil {
					errCh <- e
					return
				}
				cur := active.Add(1)
				for {
					old := peak.Load()
					if cur <= old || peak.CompareAndSwap(old, cur) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				active.Add(-1)
				lease.Release()
			}(pool)
		}
		close(start)
		wg.Wait()
		close(errCh)

		for e := range errCh {
			t.Fatalf("shared pool submit error: %v", e)
		}
		if peak.Load() > instCap {
			t.Fatalf("combined peak across shared pools = %d, exceeds instance capacity %d", peak.Load(), instCap)
		}
		waitPoolIdle(t, s, "pool-a", 2*time.Second)
		waitPoolIdle(t, s, "pool-b", 2*time.Second)
		if snap, _ := s.InstanceSnapshot("shared-w2"); snap.LocalReserved != 0 {
			t.Fatalf("final LocalReserved = %d, want 0", snap.LocalReserved)
		}
	})
}

func TestC1StrictFIFOQueueFullZeroCapAndDuplicateRelease(t *testing.T) {
	t.Run("C1-T05_T06_T09 严格 FIFO、队列满立即拒绝与释放后立即唤醒队首", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "fifo",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		ctx := context.Background()
		leaseA, err := s.Submit(ctx, "fifo", time.Now().Add(5*time.Second))
		if err != nil {
			t.Fatalf("submit A: %v", err)
		}

		// 按确定性顺序确认 B 入队，再确认 C 入队（不依赖 goroutine 随机调度猜测入队顺序）。
		chB := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "fifo", time.Now().Add(5*time.Second))
			chB <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "fifo", 1, 2*time.Second)

		chC := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "fifo", time.Now().Add(5*time.Second))
			chC <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "fifo", 2, 2*time.Second)

		// C1-T06：队列容量 2 已满，D 必须立即被 ErrQueueFull 拒绝。
		tReject := time.Now()
		if lD, errD := s.Submit(ctx, "fifo", time.Now().Add(5*time.Second)); !errors.Is(errD, ErrQueueFull) || lD != nil {
			t.Fatalf("submit D while queue full = (%v, %v), want (nil, ErrQueueFull)", lD, errD)
		}
		if elapsed := time.Since(tReject); elapsed > 200*time.Millisecond {
			t.Fatalf("queue full reject took %v, expected immediate reject", elapsed)
		}

		// C1-T09 + C1-T05：释放 A 后立即唤醒队首 B（C 仍留在队中，且新来者不得插队）。
		tWake := time.Now()
		leaseA.Release()
		resB := waitSubmitResult(t, "fifo-b", chB, 2*time.Second)
		if resB.err != nil {
			t.Fatalf("B failed: %v", resB.err)
		}
		if elapsed := time.Since(tWake); elapsed > 200*time.Millisecond {
			resB.lease.Release()
			t.Fatalf("wakeup took %v, expected immediate wakeup without polling", elapsed)
		}

		// B 持有唯一名额期间，C 仍在队列头（Queued==1），新提交 E 只能排在 C 之后不得插队。
		waitPoolQueued(t, s, "fifo", 1, 2*time.Second)
		chE := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "fifo", time.Now().Add(5*time.Second))
			chE <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "fifo", 2, 2*time.Second)

		resB.lease.Release()
		// 必须是 C 先于 E 获得名额。
		resC := waitSubmitResult(t, "fifo-c", chC, 2*time.Second)
		if resC.err != nil {
			t.Fatalf("C failed: %v", resC.err)
		}
		select {
		case unexpected := <-chE:
			if unexpected.lease != nil {
				unexpected.lease.Release()
			}
			t.Fatalf("newcomer E bypassed queued C: %+v", unexpected)
		default:
		}

		resC.lease.Release()
		resE := waitSubmitResult(t, "fifo-e", chE, 2*time.Second)
		if resE.err != nil {
			t.Fatalf("E failed: %v", resE.err)
		}
		resE.lease.Release()
		waitPoolIdle(t, s, "fifo", 2*time.Second)
	})

	t.Run("C1-T07 QueueCapacity=0 直接派发或快速拒绝", func(t *testing.T) {
		s, err := New(Config{
			Pools: []PoolConfig{{
				Name:          "remote-noq",
				Capacity:      1,
				QueueCapacity: 0,
				Direct:        true,
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		ctx := context.Background()
		l1, err := s.Submit(ctx, "remote-noq", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}

		if l2, err2 := s.Submit(ctx, "remote-noq", time.Now().Add(3*time.Second)); !errors.Is(err2, ErrCapacityFull) || l2 != nil {
			t.Fatalf("submit 2 with QueueCapacity=0 = (%v, %v), want (nil, ErrCapacityFull)", l2, err2)
		}
		if snap, _ := s.PoolSnapshot("remote-noq"); snap.Running != 1 || snap.Queued != 0 {
			t.Fatalf("snapshot = %+v, want running=1 queued=0", snap)
		}

		l1.Release()
		l3, err := s.Submit(ctx, "remote-noq", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 3 after release: %v", err)
		}
		l3.Release()
		waitPoolIdle(t, s, "remote-noq", 2*time.Second)
	})

	t.Run("C1-T08 重复释放不会容量下溢也不会误放行额外任务", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "dup-rel",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  3 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		ctx := context.Background()
		l1, err := s.Submit(ctx, "dup-rel", time.Now().Add(3*time.Second))
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}

		ch2 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "dup-rel", time.Now().Add(3*time.Second))
			ch2 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "dup-rel", 1, 2*time.Second)

		ch3 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx, "dup-rel", time.Now().Add(3*time.Second))
			ch3 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "dup-rel", 2, 2*time.Second)

		// 并发重复调用 8 次 l1.Release()：只允许放行队首 ch2，严禁误放行 ch3 或造成计数下溢。
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				l1.Release()
			}()
		}
		wg.Wait()

		r2 := waitSubmitResult(t, "dup-rel-req2", ch2, 2*time.Second)
		if r2.err != nil {
			t.Fatalf("req2 failed: %v", r2.err)
		}
		waitPoolQueued(t, s, "dup-rel", 1, 2*time.Second)
		pSnap, _ := s.PoolSnapshot("dup-rel")
		iSnap, _ := s.InstanceSnapshot("w1")
		if pSnap.Running != 1 || iSnap.LocalReserved != 1 || pSnap.Queued != 1 {
			r2.lease.Release()
			t.Fatalf("after duplicate release snapshots = (pool=%+v inst=%+v), want running=1 reserved=1 queued=1", pSnap, iSnap)
		}
		select {
		case bad := <-ch3:
			if bad.lease != nil {
				bad.lease.Release()
			}
			t.Fatalf("duplicate release erroneously dispatched req3 while req2 still running")
		default:
		}

		r2.lease.Release()
		r3 := waitSubmitResult(t, "dup-rel-req3", ch3, 2*time.Second)
		if r3.err != nil {
			t.Fatalf("req3 failed: %v", r3.err)
		}
		r3.lease.Release()
		waitPoolIdle(t, s, "dup-rel", 2*time.Second)
	})
}

func TestC1CancelTimeoutsNoBackendAndClose(t *testing.T) {
	t.Run("C1-T10 排队取消恢复队列容量且取消与派发竞争零泄漏", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "cancel-pool",
				Capacity:      1,
				QueueCapacity: 1,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		l1, err := s.Submit(context.Background(), "cancel-pool", time.Now().Add(5*time.Second))
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}

		ctx2, cancel2 := context.WithCancel(context.Background())
		ch2 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(ctx2, "cancel-pool", time.Now().Add(5*time.Second))
			ch2 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "cancel-pool", 1, 2*time.Second)

		// 队列已满，探测应被拒绝。
		if _, errFull := s.Submit(context.Background(), "cancel-pool", time.Now().Add(5*time.Second)); !errors.Is(errFull, ErrQueueFull) {
			l1.Release()
			cancel2()
			t.Fatalf("probe while full err = %v, want ErrQueueFull", errFull)
		}

		// 取消排队中的 req2：队列容量必须立即归零并允许 req3 入队。
		cancel2()
		r2 := waitSubmitResult(t, "cancel-req2", ch2, 2*time.Second)
		if !errors.Is(r2.err, context.Canceled) || r2.lease != nil {
			l1.Release()
			t.Fatalf("canceled queued req2 = (%v, %v), want (nil, context.Canceled)", r2.lease, r2.err)
		}
		waitPoolQueued(t, s, "cancel-pool", 0, 2*time.Second)

		ch3 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(context.Background(), "cancel-pool", time.Now().Add(5*time.Second))
			ch3 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "cancel-pool", 1, 2*time.Second)

		l1.Release()
		r3 := waitSubmitResult(t, "recover-req3", ch3, 2*time.Second)
		if r3.err != nil {
			t.Fatalf("req3 failed: %v", r3.err)
		}
		r3.lease.Release()
		waitPoolIdle(t, s, "cancel-pool", 2*time.Second)

		// 取消与释放派发同步屏障竞争 20 轮：绝不泄漏预留名额。
		for round := 0; round < 20; round++ {
			hold, err := s.Submit(context.Background(), "cancel-pool", time.Now().Add(5*time.Second))
			if err != nil {
				t.Fatalf("round %d hold: %v", round, err)
			}
			rCtx, rCancel := context.WithCancel(context.Background())
			rCh := make(chan submitResult, 1)
			go func() {
				l, e := s.Submit(rCtx, "cancel-pool", time.Now().Add(5*time.Second))
				rCh <- submitResult{lease: l, err: e}
			}()
			waitPoolQueued(t, s, "cancel-pool", 1, 2*time.Second)

			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); hold.Release() }()
			go func() { defer wg.Done(); rCancel() }()
			wg.Wait()

			res := waitSubmitResult(t, "race-cancel-dispatch", rCh, 2*time.Second)
			if res.lease != nil {
				res.lease.Release()
			} else if !errors.Is(res.err, context.Canceled) {
				t.Fatalf("round %d unexpected err: %v", round, res.err)
			}
			waitPoolIdle(t, s, "cancel-pool", 2*time.Second)
			if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
				t.Fatalf("round %d leaked LocalReserved=%d", round, is.LocalReserved)
			}
		}
	})

	t.Run("C1-T11 排队超时与请求总超时严格区分且派发后不被排队定时器误杀", func(t *testing.T) {
		s, err := New(Config{
			Pools: []PoolConfig{{
				Name:          "timeout-pool",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  60 * time.Millisecond,
				Direct:        true,
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		// 1. 先拿到唯一名额并持续持有超过 MaxQueueWait（验证已派发任务不受排队超时影响）。
		hold, err := s.Submit(context.Background(), "timeout-pool", time.Now().Add(5*time.Second))
		if err != nil {
			t.Fatalf("hold: %v", err)
		}
		defer hold.Release()

		// 2. MaxQueueWait(60ms) < reqDeadline(5s) -> 返回 ErrQueueTimeout。
		if l, e := s.Submit(context.Background(), "timeout-pool", time.Now().Add(5*time.Second)); !errors.Is(e, ErrQueueTimeout) || l != nil {
			t.Fatalf("queue wait timeout = (%v, %v), want (nil, ErrQueueTimeout)", l, e)
		}

		// 3. reqDeadline(25ms) < MaxQueueWait(60ms) -> 必须返回 ErrRequestTimeout（MaxQueueWait 不得延长总预算）。
		if l, e := s.Submit(context.Background(), "timeout-pool", time.Now().Add(25*time.Millisecond)); !errors.Is(e, ErrRequestTimeout) || l != nil {
			t.Fatalf("request deadline before queue wait = (%v, %v), want (nil, ErrRequestTimeout)", l, e)
		}

		// 确认 hold 持有远超 60ms 后仍安然有效，队列已清空。
		waitPoolQueued(t, s, "timeout-pool", 0, 2*time.Second)
		if snap, _ := s.PoolSnapshot("timeout-pool"); snap.Running != 1 {
			t.Fatalf("running after queue timeouts = %d, want 1", snap.Running)
		}
		hold.Release()
		waitPoolIdle(t, s, "timeout-pool", 2*time.Second)
	})

	t.Run("已知无可用后端时直接返回 ErrNoAvailableBackend 不误排队", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "down-w1", Capacity: 4, Unavailable: true}},
			Pools: []PoolConfig{{
				Name:          "no-backend",
				Capacity:      4,
				QueueCapacity: 4,
				MaxQueueWait:  3 * time.Second,
				InstanceIDs:   []string{"down-w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		if l, e := s.Submit(context.Background(), "no-backend", time.Now().Add(3*time.Second)); !errors.Is(e, ErrNoAvailableBackend) || l != nil {
			t.Fatalf("submit with no available backend = (%v, %v), want (nil, ErrNoAvailableBackend)", l, e)
		}
		if snap, _ := s.PoolSnapshot("no-backend"); snap.Queued != 0 || snap.Running != 0 {
			t.Fatalf("snapshot = %+v, want queued=0 running=0", snap)
		}
	})

	t.Run("C1-T12 调度器关闭后唤醒等待者、拒绝新提交且允许在途任务安全释放", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "close-pool",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		inFlight, err := s.Submit(context.Background(), "close-pool", time.Now().Add(5*time.Second))
		if err != nil {
			t.Fatalf("in-flight submit: %v", err)
		}

		chW1 := make(chan submitResult, 1)
		chW2 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(context.Background(), "close-pool", time.Now().Add(5*time.Second))
			chW1 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "close-pool", 1, 2*time.Second)
		go func() {
			l, e := s.Submit(context.Background(), "close-pool", time.Now().Add(5*time.Second))
			chW2 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "close-pool", 2, 2*time.Second)

		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		for _, tc := range []struct {
			name string
			ch   <-chan submitResult
		}{{"w1", chW1}, {"w2", chW2}} {
			r := waitSubmitResult(t, tc.name, tc.ch, 2*time.Second)
			if !errors.Is(r.err, ErrClosed) || r.lease != nil {
				t.Fatalf("%s after Close = (%v, %v), want (nil, ErrClosed)", tc.name, r.lease, r.err)
			}
		}

		// 关闭后的新提交立即返回 ErrClosed。
		if l, e := s.Submit(context.Background(), "close-pool", time.Now().Add(5*time.Second)); !errors.Is(e, ErrClosed) || l != nil {
			t.Fatalf("new submit after Close = (%v, %v), want (nil, ErrClosed)", l, e)
		}

		// 在途任务在 Close 后释放不能死锁，且准确把运行数与实例预留归零。
		inFlight.Release()
		pSnap, _ := s.PoolSnapshot("close-pool")
		iSnap, _ := s.InstanceSnapshot("w1")
		if pSnap.Running != 0 || pSnap.Queued != 0 || !pSnap.Closed || iSnap.LocalReserved != 0 {
			t.Fatalf("post-close snapshots = (pool=%+v inst=%+v)", pSnap, iSnap)
		}
	})
}
