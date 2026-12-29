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

func TestSchedulerP1_01FreshClockChecksAtDispatchAndBudgetClassification(t *testing.T) {
	// C1-01 回归：验证直接准入、队列派发、批量派发、定时器重设均按最新时间核对，
	// 绝不复用调度事件早期的过期 now 快照，且双预算均已到期时严格按先到期预算一致归类。
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	t.Run("直接准入前时钟到达总截止返回ErrRequestTimeout且不占名额", func(t *testing.T) {
		var mu sync.Mutex
		cur := base
		var calls atomic.Int32
		s, err := New(Config{
			Now: func() time.Time {
				// Submit 入口检查(1) 在期限内，第 2 次（handleSubmit 直接准入边界复核）跃进至总截止时刻。
				mu.Lock()
				defer mu.Unlock()
				if calls.Add(1) >= 2 {
					cur = base.Add(time.Second)
				}
				return cur
			},
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "direct-check",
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

		lease, err := s.Submit(context.Background(), "direct-check", base.Add(time.Second))
		if lease != nil {
			lease.Release()
		}
		if !errors.Is(err, ErrRequestTimeout) {
			t.Fatalf("direct admit at expired boundary = (%v, %v), want (nil, ErrRequestTimeout)", lease, err)
		}
		waitPoolIdle(t, s, "direct-check", 2*time.Second)
		if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
			t.Fatalf("LocalReserved = %d, want 0", is.LocalReserved)
		}
	})

	t.Run("同轮与跨轮时钟推进2s且A释放绝不派发已超排队截止的B", func(t *testing.T) {
		var (
			mu       sync.Mutex
			cur      = base
			armed    bool
			advanced bool
			holdA    *Lease
			schedRef *Scheduler
		)
		s, err := New(Config{
			Now: func() time.Time {
				mu.Lock()
				shouldCheck := armed && !advanced && schedRef != nil
				sLocal := schedRef
				mu.Unlock()

				// 精确语义触发点：当 B 已进入等待队列（Queued==1）后的首次 Now()（即同轮 dispatchFront 边界）
				// 推进时钟 2s 并同步释放 A；若复用旧 now 快照会把 Lease 错发给已超期的 B。
				if shouldCheck {
					if snap, ok := sLocal.PoolSnapshot("same-turn-stale"); ok && snap.Queued == 1 {
						var releaseTarget *Lease
						mu.Lock()
						if armed && !advanced {
							advanced = true
							cur = base.Add(2 * time.Second)
							releaseTarget = holdA
						}
						mu.Unlock()
						if releaseTarget != nil {
							releaseTarget.Release()
						}
					}
				}

				mu.Lock()
				now := cur
				mu.Unlock()
				return now
			},
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "same-turn-stale",
				Capacity:      1,
				QueueCapacity: 1,
				MaxQueueWait:  time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		mu.Lock()
		schedRef = s
		mu.Unlock()
		t.Cleanup(func() { _ = s.Close() })

		// 场景 1（跨轮释放）：B 入队 -> 时钟跃进 2s -> 释放 A -> B 必须返回 ErrQueueTimeout。
		holdA, err = s.Submit(context.Background(), "same-turn-stale", base.Add(10*time.Second))
		if err != nil {
			t.Fatalf("submit A: %v", err)
		}
		chB := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(context.Background(), "same-turn-stale", base.Add(10*time.Second))
			chB <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "same-turn-stale", 1, 2*time.Second)

		mu.Lock()
		cur = base.Add(2 * time.Second)
		mu.Unlock()
		holdA.Release()

		resB := waitSubmitResult(t, "expired-b-on-release", chB, 2*time.Second)
		if resB.lease != nil {
			resB.lease.Release()
		}
		if !errors.Is(resB.err, ErrQueueTimeout) {
			t.Fatalf("expired B after 2s jump = (%v, %v), want (nil, ErrQueueTimeout)", resB.lease, resB.err)
		}
		waitPoolIdle(t, s, "same-turn-stale", 2*time.Second)

		// 场景 2（同轮边界）：A 再次占位，激活 armed 使 B 入队后的同轮 dispatchFront 前推进 2s 并同步释放 A。
		mu.Lock()
		cur = base
		mu.Unlock()
		holdA, err = s.Submit(context.Background(), "same-turn-stale", base.Add(10*time.Second))
		if err != nil {
			t.Fatalf("submit A2: %v", err)
		}
		defer holdA.Release()

		mu.Lock()
		armed = true
		advanced = false
		mu.Unlock()
		lB2, errB2 := s.Submit(context.Background(), "same-turn-stale", base.Add(10*time.Second))
		if lB2 != nil {
			lB2.Release()
		}
		if !errors.Is(errB2, ErrQueueTimeout) {
			t.Fatalf("same-turn stale B2 = (%v, %v), want (nil, ErrQueueTimeout)", lB2, errB2)
		}
		waitPoolIdle(t, s, "same-turn-stale", 2*time.Second)
		if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
			t.Fatalf("LocalReserved = %d, want 0", is.LocalReserved)
		}
	})

	t.Run("批量派发期间时钟跃过第二队首截止仅派发第一队首并保持容量精确", func(t *testing.T) {
		var (
			mu          sync.Mutex
			cur         = base
			batchActive bool
			batchCalls  int
		)
		s, err := New(Config{
			Now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				if batchActive {
					batchCalls++
					// 第 1 次检查（W1）：T0+500ms（仍在 1s 内，允许派发）；
					// 第 2 次检查（W2，同一次 dispatchFront 循环）：T0+2s（已超 1s，必须淘汰）。
					if batchCalls == 1 {
						cur = base.Add(500 * time.Millisecond)
					} else {
						cur = base.Add(2 * time.Second)
					}
				}
				return cur
			},
			Instances: []InstanceConfig{{ID: "w2", Capacity: 2}},
			Pools: []PoolConfig{{
				Name:          "batch-dispatch",
				Capacity:      2,
				QueueCapacity: 2,
				MaxQueueWait:  time.Second,
				InstanceIDs:   []string{"w2"},
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })

		h1, err := s.Submit(context.Background(), "batch-dispatch", base.Add(10*time.Second))
		if err != nil {
			t.Fatalf("hold 1: %v", err)
		}
		h2, err := s.Submit(context.Background(), "batch-dispatch", base.Add(10*time.Second))
		if err != nil {
			h1.Release()
			t.Fatalf("hold 2: %v", err)
		}

		ch1 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(context.Background(), "batch-dispatch", base.Add(10*time.Second))
			ch1 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "batch-dispatch", 1, 2*time.Second)

		ch2 := make(chan submitResult, 1)
		go func() {
			l, e := s.Submit(context.Background(), "batch-dispatch", base.Add(10*time.Second))
			ch2 <- submitResult{lease: l, err: e}
		}()
		waitPoolQueued(t, s, "batch-dispatch", 2, 2*time.Second)

		// 同时释放 2 个槽位，开启批量派发步进时钟。
		mu.Lock()
		batchActive = true
		mu.Unlock()
		h1.Release()
		h2.Release()

		r1 := waitSubmitResult(t, "batch-w1", ch1, 2*time.Second)
		r2 := waitSubmitResult(t, "batch-w2", ch2, 2*time.Second)
		if r1.err != nil || r1.lease == nil {
			if r2.lease != nil {
				r2.lease.Release()
			}
			t.Fatalf("batch W1 = (%v, %v), want valid lease", r1.lease, r1.err)
		}
		if r2.lease != nil {
			r2.lease.Release()
		}
		if !errors.Is(r2.err, ErrQueueTimeout) {
			r1.lease.Release()
			t.Fatalf("batch W2 after mid-batch clock jump = (%v, %v), want (nil, ErrQueueTimeout)", r2.lease, r2.err)
		}

		// 仅有 W1 占用 1 个名额，释放 W1 后全部归零。
		if pSnap, _ := s.PoolSnapshot("batch-dispatch"); pSnap.Running != 1 || pSnap.Queued != 0 {
			r1.lease.Release()
			t.Fatalf("pool snapshot after batch = %+v, want Running=1 Queued=0", pSnap)
		}
		r1.lease.Release()
		waitPoolIdle(t, s, "batch-dispatch", 2*time.Second)
		if is, _ := s.InstanceSnapshot("w2"); is.LocalReserved != 0 {
			t.Fatalf("LocalReserved = %d, want 0", is.LocalReserved)
		}
	})

	t.Run("双预算均已到期按先到期预算一致归类且客户端取消最高优先", func(t *testing.T) {
		cases := []struct {
			name         string
			maxQueueWait time.Duration
			reqOffset    time.Duration
			jumpTo       time.Duration
			cancelClient bool
			wantErr      error
		}{
			{name: "排队预算先到期_1s_早于总预算_1.5s", maxQueueWait: time.Second, reqOffset: 1500 * time.Millisecond, jumpTo: 2 * time.Second, wantErr: ErrQueueTimeout},
			{name: "总预算先到期_1s_早于排队预算_2s", maxQueueWait: 2 * time.Second, reqOffset: time.Second, jumpTo: 2 * time.Second, wantErr: ErrRequestTimeout},
			{name: "双预算同时到期_1s_归类总超时", maxQueueWait: time.Second, reqOffset: time.Second, jumpTo: 2 * time.Second, wantErr: ErrRequestTimeout},
			{name: "双预算均到期但客户端取消优先返回Canceled", maxQueueWait: time.Second, reqOffset: 1500 * time.Millisecond, jumpTo: 2 * time.Second, cancelClient: true, wantErr: context.Canceled},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var mu sync.Mutex
				cur := base
				s, err := New(Config{
					Now: func() time.Time {
						mu.Lock()
						defer mu.Unlock()
						return cur
					},
					Pools: []PoolConfig{{
						Name:          "classify",
						Capacity:      1,
						QueueCapacity: 1,
						MaxQueueWait:  tc.maxQueueWait,
						Direct:        true,
					}},
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				t.Cleanup(func() { _ = s.Close() })

				hold, err := s.Submit(context.Background(), "classify", base.Add(10*time.Second))
				if err != nil {
					t.Fatalf("hold: %v", err)
				}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ch := make(chan submitResult, 1)
				go func() {
					l, e := s.Submit(ctx, "classify", base.Add(tc.reqOffset))
					ch <- submitResult{lease: l, err: e}
				}()
				waitPoolQueued(t, s, "classify", 1, 2*time.Second)

				mu.Lock()
				cur = base.Add(tc.jumpTo)
				mu.Unlock()
				if tc.cancelClient {
					cancel()
				}
				hold.Release()

				res := waitSubmitResult(t, tc.name, ch, 2*time.Second)
				if res.lease != nil {
					res.lease.Release()
				}
				if !errors.Is(res.err, tc.wantErr) {
					t.Fatalf("%s: got (%v, %v), want (nil, %v)", tc.name, res.lease, res.err, tc.wantErr)
				}
				waitPoolIdle(t, s, "classify", 2*time.Second)
			})
		}
	})

	t.Run("定时器重设按最新时间计算而非复用入队旧快照", func(t *testing.T) {
		var (
			mu          sync.Mutex
			cur         = base
			queuedReads int
			schedRef    *Scheduler
		)
		s, err := New(Config{
			Now: func() time.Time {
				mu.Lock()
				sLocal := schedRef
				mu.Unlock()
				if sLocal != nil {
					if snap, ok := sLocal.PoolSnapshot("fresh-timer"); ok && snap.Queued == 1 {
						mu.Lock()
						queuedReads++
						// 第 1 次在 dispatchFront，第 2 次在 evictInactive，第 3 次在 armTimer：
						// 在 armTimer 读取最新时间时时钟已推进 10s（超过 MaxQueueWait=10s），
						// 若 armTimer 使用最新时间则 d=0 立即触发定时器淘汰，绝不白等 10s。
						if queuedReads >= 3 {
							cur = base.Add(10 * time.Second)
						}
						now := cur
						mu.Unlock()
						return now
					}
				}
				mu.Lock()
				now := cur
				mu.Unlock()
				return now
			},
			Pools: []PoolConfig{{
				Name:          "fresh-timer",
				Capacity:      1,
				QueueCapacity: 1,
				MaxQueueWait:  10 * time.Second,
				Direct:        true,
			}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		mu.Lock()
		schedRef = s
		mu.Unlock()
		t.Cleanup(func() { _ = s.Close() })

		hold, err := s.Submit(context.Background(), "fresh-timer", base.Add(30*time.Second))
		if err != nil {
			t.Fatalf("hold: %v", err)
		}
		defer hold.Release()

		start := time.Now()
		l, e := s.Submit(context.Background(), "fresh-timer", base.Add(30*time.Second))
		if l != nil {
			l.Release()
		}
		if !errors.Is(e, ErrQueueTimeout) {
			t.Fatalf("fresh-timer submit = (%v, %v), want (nil, ErrQueueTimeout)", l, e)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("armTimer took %v, expected immediate 0-delay eviction on fresh clock", elapsed)
		}
	})
}

func TestSchedulerP1_02UnconsumedEnqueueEventsNeverBlockCoreOperations(t *testing.T) {
	// C1-02 回归：即使观测端完全不消费 EnqueueEvents（包括无缓冲通道与已满缓冲通道），
	// 调度循环仍可正常完成入队、容量释放、客户端取消（Submit 立即返回）与 Close() 退出。
	cases := []struct {
		name     string
		makeChan func() chan EnqueueEvent
	}{
		{name: "无缓冲观测通道无人消费", makeChan: func() chan EnqueueEvent { return make(chan EnqueueEvent) }},
		{name: "已满有界观测通道无人消费", makeChan: func() chan EnqueueEvent {
			ch := make(chan EnqueueEvent, 1)
			ch <- EnqueueEvent{Pool: "prefilled", QueueDepth: 99}
			return ch
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unconsumed := tc.makeChan()
			s, err := New(Config{
				EnqueueEvents: unconsumed,
				Instances:     []InstanceConfig{{ID: "w1", Capacity: 1}},
				Pools: []PoolConfig{{
					Name:          "nonblock-obs",
					Capacity:      1,
					QueueCapacity: 2,
					MaxQueueWait:  5 * time.Second,
					InstanceIDs:   []string{"w1"},
				}},
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			holdA, err := s.Submit(context.Background(), "nonblock-obs", time.Now().Add(5*time.Second))
			if err != nil {
				t.Fatalf("submit A: %v", err)
			}

			ctxB, cancelB := context.WithCancel(context.Background())
			chB := make(chan submitResult, 1)
			go func() {
				l, e := s.Submit(ctxB, "nonblock-obs", time.Now().Add(5*time.Second))
				chB <- submitResult{lease: l, err: e}
			}()
			waitPoolQueued(t, s, "nonblock-obs", 1, 2*time.Second)

			chC := make(chan submitResult, 1)
			go func() {
				l, e := s.Submit(context.Background(), "nonblock-obs", time.Now().Add(5*time.Second))
				chC <- submitResult{lease: l, err: e}
			}()
			waitPoolQueued(t, s, "nonblock-obs", 2, 2*time.Second)

			// 1. 取消排队中的 B：Submit 必须立即返回 context.Canceled，不受未消费通道阻塞。
			cancelB()
			rB := waitSubmitResult(t, "cancel-B-unconsumed", chB, 500*time.Millisecond)
			if rB.lease != nil || !errors.Is(rB.err, context.Canceled) {
				if rB.lease != nil {
					rB.lease.Release()
				}
				t.Fatalf("canceled B = (%v, %v), want (nil, context.Canceled)", rB.lease, rB.err)
			}

			// 2. 释放 A：队首 C 立即取得 Lease。
			holdA.Release()
			rC := waitSubmitResult(t, "dispatch-C-unconsumed", chC, 500*time.Millisecond)
			if rC.err != nil || rC.lease == nil {
				t.Fatalf("dispatched C = (%v, %v), want valid lease", rC.lease, rC.err)
			}

			// 3. 再次入队 D 并调用 Close()：D 立即收到 ErrClosed 且 Close() 在 500ms 内返回。
			chD := make(chan submitResult, 1)
			go func() {
				l, e := s.Submit(context.Background(), "nonblock-obs", time.Now().Add(5*time.Second))
				chD <- submitResult{lease: l, err: e}
			}()
			waitPoolQueued(t, s, "nonblock-obs", 1, 2*time.Second)

			closeDone := make(chan error, 1)
			go func() { closeDone <- s.Close() }()
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("Close err: %v", err)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("Scheduler.Close() blocked while EnqueueEvents was unconsumed")
			}

			rD := waitSubmitResult(t, "closed-D-unconsumed", chD, 500*time.Millisecond)
			if rD.lease != nil || !errors.Is(rD.err, ErrClosed) {
				t.Fatalf("closed D = (%v, %v), want (nil, ErrClosed)", rD.lease, rD.err)
			}

			// 4. 在途 C 在 Close 后释放同样安全归零。
			rC.lease.Release()
			if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
				t.Fatalf("final LocalReserved = %d, want 0", is.LocalReserved)
			}
		})
	}
}
