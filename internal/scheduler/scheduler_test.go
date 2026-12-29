package scheduler

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type submitResult struct {
	lease *Lease
	err   error
}

func newTestScheduler(t *testing.T, cfg Config) *Scheduler {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New scheduler: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func submitAsync(s *Scheduler, ctx context.Context, pool string, deadline time.Time) <-chan submitResult {
	ch := make(chan submitResult, 1)
	go func() {
		l, e := s.Submit(ctx, pool, deadline)
		ch <- submitResult{lease: l, err: e}
	}()
	return ch
}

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

func updateMax(peak *atomic.Int32, cur int32) {
	for {
		old := peak.Load()
		if cur <= old || peak.CompareAndSwap(old, cur) {
			return
		}
	}
}

// TestLocalReservationNeverExceedsCapacity 是 ROADMAP 指定的 C1-T01 回归测试：
// 并发派发期间单个推理实例的 local_reserved 峰值与实际并行持有的 Lease 峰值严禁超过实例硬上限，
// 且全部请求完成后池与实例账目严格归零。
func TestLocalReservationNeverExceedsCapacity(t *testing.T) {
	const (
		instCap  = 4
		totalReq = 48
	)
	s := newTestScheduler(t, Config{
		Instances: []InstanceConfig{{ID: "worker-1", Capacity: instCap}},
		Pools: []PoolConfig{{
			Name:          "local-chat",
			Capacity:      instCap,
			QueueCapacity: 64,
			MaxQueueWait:  5 * time.Second,
			InstanceIDs:   []string{"worker-1"},
		}},
	})

	var (
		activeNow, peak, completed, w1Entered atomic.Int32
		firstWave, wg                         sync.WaitGroup
		releaseW1                             = make(chan struct{})
		start                                 = make(chan struct{})
		errCh                                 = make(chan error, totalReq)
	)
	firstWave.Add(instCap)

	for i := 0; i < totalReq; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			lease, err := s.Submit(ctx, "local-chat", time.Now().Add(5*time.Second))
			if err != nil {
				errCh <- err
				return
			}
			updateMax(&peak, activeNow.Add(1))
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

	if snap, ok := s.InstanceSnapshot("worker-1"); !ok || snap.LocalReserved != instCap {
		close(releaseW1)
		wg.Wait()
		t.Fatalf("saturated InstanceSnapshot = (%+v, %v), want LocalReserved=%d", snap, ok, instCap)
	}
	close(releaseW1)
	wg.Wait()
	close(errCh)

	for e := range errCh {
		t.Fatalf("unexpected concurrent submit error: %v", e)
	}
	if completed.Load() != totalReq || peak.Load() != instCap {
		t.Fatalf("completed=%d peak=%d, want completed=%d peak=%d", completed.Load(), peak.Load(), totalReq, instCap)
	}
	waitPoolIdle(t, s, "local-chat", 2*time.Second)
	if snap, _ := s.InstanceSnapshot("worker-1"); snap.LocalReserved != 0 {
		t.Fatalf("final LocalReserved = %d, want 0", snap.LocalReserved)
	}
}

func TestC1PoolAndInstanceCapacityBounds(t *testing.T) {
	// C1-T02 / C1-T03：验证池上限与实例上限较严者决定有效并行度。
	cases := []struct {
		name    string
		poolCap int
		instCap int
		effCap  int
	}{
		{name: "C1-T02_池上限小于实例上限", poolCap: 2, instCap: 4, effCap: 2},
		{name: "C1-T03_池上限大于实例上限", poolCap: 4, instCap: 2, effCap: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestScheduler(t, Config{
				Instances: []InstanceConfig{{ID: "w1", Capacity: tc.instCap}},
				Pools: []PoolConfig{{
					Name:          "bound-pool",
					Capacity:      tc.poolCap,
					QueueCapacity: 2,
					MaxQueueWait:  3 * time.Second,
					InstanceIDs:   []string{"w1"},
				}},
			})

			ctx, dl := context.Background(), time.Now().Add(3*time.Second)
			held := make([]*Lease, tc.effCap)
			for i := range held {
				l, err := s.Submit(ctx, "bound-pool", dl)
				if err != nil {
					t.Fatalf("submit %d: %v", i+1, err)
				}
				held[i] = l
				defer l.Release()
			}

			chNext := submitAsync(s, ctx, "bound-pool", dl)
			waitPoolQueued(t, s, "bound-pool", 1, 2*time.Second)

			pSnap, _ := s.PoolSnapshot("bound-pool")
			iSnap, _ := s.InstanceSnapshot("w1")
			if pSnap.Running != tc.effCap || iSnap.LocalReserved != tc.effCap {
				t.Fatalf("snapshots = (pool=%+v, inst=%+v), want running=reserved=%d", pSnap, iSnap, tc.effCap)
			}

			held[0].Release()
			r := waitSubmitResult(t, tc.name+"-next", chNext, 2*time.Second)
			if r.err != nil {
				t.Fatalf("queued submit err: %v", r.err)
			}
			r.lease.Release()
			for _, l := range held[1:] {
				l.Release()
			}
			waitPoolIdle(t, s, "bound-pool", 2*time.Second)
		})
	}
}

func TestC1SharedInstanceAcrossTwoPoolsNoOversellAndCrossPoolWakeup(t *testing.T) {
	// C1-T04：两个逻辑模型池共享同一个物理实例，合计 local_reserved 不超卖且跨池释放即刻唤醒。
	t.Run("池A释放后立即跨池唤醒池B等待队首", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Instances: []InstanceConfig{{ID: "shared-w1", Capacity: 1}},
			Pools: []PoolConfig{
				{Name: "pool-a", Capacity: 2, QueueCapacity: 2, MaxQueueWait: 3 * time.Second, InstanceIDs: []string{"shared-w1"}},
				{Name: "pool-b", Capacity: 2, QueueCapacity: 2, MaxQueueWait: 3 * time.Second, InstanceIDs: []string{"shared-w1"}},
			},
		})

		dl := time.Now().Add(3 * time.Second)
		leaseA, err := s.Submit(context.Background(), "pool-a", dl)
		if err != nil || leaseA.InstanceID() != "shared-w1" {
			t.Fatalf("pool-a submit = (%v, %v), want shared-w1", leaseA, err)
		}

		chB := submitAsync(s, context.Background(), "pool-b", dl)
		waitPoolQueued(t, s, "pool-b", 1, 2*time.Second)

		releasedAt := time.Now()
		leaseA.Release()

		resB := waitSubmitResult(t, "cross-pool-wake-b", chB, 2*time.Second)
		if resB.err != nil || resB.lease.InstanceID() != "shared-w1" {
			t.Fatalf("pool-b submit after pool-a release = (%v, %v)", resB.lease, resB.err)
		}
		if elapsed := time.Since(releasedAt); elapsed > 500*time.Millisecond {
			resB.lease.Release()
			t.Fatalf("cross-pool wakeup took %v, expected immediate wakeup", elapsed)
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
		s := newTestScheduler(t, Config{
			Instances: []InstanceConfig{{ID: "shared-w2", Capacity: instCap}},
			Pools: []PoolConfig{
				{Name: "pool-a", Capacity: 4, QueueCapacity: 32, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"shared-w2"}},
				{Name: "pool-b", Capacity: 4, QueueCapacity: 32, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"shared-w2"}},
			},
		})

		var active, peak atomic.Int32
		var wg sync.WaitGroup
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
				lease, err := s.Submit(ctx, p, time.Now().Add(5*time.Second))
				if err != nil {
					errCh <- err
					return
				}
				updateMax(&peak, active.Add(1))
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
			t.Fatalf("combined peak across shared pools = %d, exceeds %d", peak.Load(), instCap)
		}
		waitPoolIdle(t, s, "pool-a", 2*time.Second)
		waitPoolIdle(t, s, "pool-b", 2*time.Second)
		if snap, _ := s.InstanceSnapshot("shared-w2"); snap.LocalReserved != 0 {
			t.Fatalf("final LocalReserved = %d, want 0", snap.LocalReserved)
		}
	})
}

func TestC1StrictFIFOQueueFullZeroCapAndDuplicateRelease(t *testing.T) {
	t.Run("C1-T05_T06_T09_严格FIFO_队满快拒与即时唤醒", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "fifo",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})

		ctx, dl := context.Background(), time.Now().Add(5*time.Second)
		leaseA, err := s.Submit(ctx, "fifo", dl)
		if err != nil {
			t.Fatalf("submit A: %v", err)
		}

		chB := submitAsync(s, ctx, "fifo", dl)
		waitPoolQueued(t, s, "fifo", 1, 2*time.Second)
		chC := submitAsync(s, ctx, "fifo", dl)
		waitPoolQueued(t, s, "fifo", 2, 2*time.Second)

		// 队满时 D 立即返回 ErrQueueFull。
		tReject := time.Now()
		if lD, errD := s.Submit(ctx, "fifo", dl); !errors.Is(errD, ErrQueueFull) || lD != nil {
			t.Fatalf("submit D while full = (%v, %v), want (nil, ErrQueueFull)", lD, errD)
		}
		if time.Since(tReject) > 200*time.Millisecond {
			t.Fatal("queue full reject was not immediate")
		}

		// 释放 A 后无轮询即刻唤醒队首 B，随后新提交 E 排在 C 后不得插队。
		tWake := time.Now()
		leaseA.Release()
		resB := waitSubmitResult(t, "fifo-b", chB, 2*time.Second)
		if resB.err != nil {
			t.Fatalf("B failed: %v", resB.err)
		}
		if time.Since(tWake) > 200*time.Millisecond {
			resB.lease.Release()
			t.Fatal("wakeup after release was not immediate")
		}

		waitPoolQueued(t, s, "fifo", 1, 2*time.Second)
		chE := submitAsync(s, ctx, "fifo", dl)
		waitPoolQueued(t, s, "fifo", 2, 2*time.Second)

		resB.lease.Release()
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

	t.Run("C1-T07_QueueCapacity为0时直派或快速拒绝", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Pools: []PoolConfig{{Name: "remote-noq", Capacity: 1, QueueCapacity: 0, Direct: true}},
		})

		ctx, dl := context.Background(), time.Now().Add(3*time.Second)
		l1, err := s.Submit(ctx, "remote-noq", dl)
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}
		if l2, err2 := s.Submit(ctx, "remote-noq", dl); !errors.Is(err2, ErrCapacityFull) || l2 != nil {
			t.Fatalf("submit 2 with QueueCapacity=0 = (%v, %v), want (nil, ErrCapacityFull)", l2, err2)
		}
		if snap, _ := s.PoolSnapshot("remote-noq"); snap.Running != 1 || snap.Queued != 0 {
			t.Fatalf("snapshot = %+v, want running=1 queued=0", snap)
		}

		l1.Release()
		l3, err := s.Submit(ctx, "remote-noq", dl)
		if err != nil {
			t.Fatalf("submit 3 after release: %v", err)
		}
		l3.Release()
		waitPoolIdle(t, s, "remote-noq", 2*time.Second)
	})

	t.Run("C1-T08_并发重复释放幂等不下溢且不误放行", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "dup-rel",
				Capacity:      1,
				QueueCapacity: 2,
				MaxQueueWait:  3 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})

		ctx, dl := context.Background(), time.Now().Add(3*time.Second)
		l1, err := s.Submit(ctx, "dup-rel", dl)
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}
		ch2 := submitAsync(s, ctx, "dup-rel", dl)
		waitPoolQueued(t, s, "dup-rel", 1, 2*time.Second)
		ch3 := submitAsync(s, ctx, "dup-rel", dl)
		waitPoolQueued(t, s, "dup-rel", 2, 2*time.Second)

		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); l1.Release() }()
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
			t.Fatalf("after duplicate release = (pool=%+v inst=%+v)", pSnap, iSnap)
		}
		select {
		case bad := <-ch3:
			if bad.lease != nil {
				bad.lease.Release()
			}
			t.Fatal("duplicate release erroneously dispatched req3 while req2 still running")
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
	t.Run("C1-T10_排队取消恢复名额且取消与派发竞争零泄漏", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools: []PoolConfig{{
				Name:          "cancel-pool",
				Capacity:      1,
				QueueCapacity: 1,
				MaxQueueWait:  5 * time.Second,
				InstanceIDs:   []string{"w1"},
			}},
		})

		dl := time.Now().Add(5 * time.Second)
		l1, err := s.Submit(context.Background(), "cancel-pool", dl)
		if err != nil {
			t.Fatalf("submit 1: %v", err)
		}

		ctx2, cancel2 := context.WithCancel(context.Background())
		ch2 := submitAsync(s, ctx2, "cancel-pool", dl)
		waitPoolQueued(t, s, "cancel-pool", 1, 2*time.Second)

		if _, errFull := s.Submit(context.Background(), "cancel-pool", dl); !errors.Is(errFull, ErrQueueFull) {
			l1.Release()
			cancel2()
			t.Fatalf("probe while full err = %v, want ErrQueueFull", errFull)
		}

		cancel2()
		r2 := waitSubmitResult(t, "cancel-req2", ch2, 2*time.Second)
		if !errors.Is(r2.err, context.Canceled) || r2.lease != nil {
			l1.Release()
			t.Fatalf("canceled queued req2 = (%v, %v), want (nil, context.Canceled)", r2.lease, r2.err)
		}
		waitPoolQueued(t, s, "cancel-pool", 0, 2*time.Second)

		ch3 := submitAsync(s, context.Background(), "cancel-pool", dl)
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
			rCh := submitAsync(s, rCtx, "cancel-pool", time.Now().Add(5*time.Second))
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

	t.Run("C1-T11_排队超时与总超时区分且已派发任务不受排队定时器影响", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Pools: []PoolConfig{{Name: "timeout-pool", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 60 * time.Millisecond, Direct: true}},
		})

		hold, err := s.Submit(context.Background(), "timeout-pool", time.Now().Add(5*time.Second))
		if err != nil {
			t.Fatalf("hold: %v", err)
		}
		defer hold.Release()

		if l, e := s.Submit(context.Background(), "timeout-pool", time.Now().Add(5*time.Second)); !errors.Is(e, ErrQueueTimeout) || l != nil {
			t.Fatalf("queue wait timeout = (%v, %v), want ErrQueueTimeout", l, e)
		}
		if l, e := s.Submit(context.Background(), "timeout-pool", time.Now().Add(25*time.Millisecond)); !errors.Is(e, ErrRequestTimeout) || l != nil {
			t.Fatalf("request deadline before queue wait = (%v, %v), want ErrRequestTimeout", l, e)
		}

		waitPoolQueued(t, s, "timeout-pool", 0, 2*time.Second)
		if snap, _ := s.PoolSnapshot("timeout-pool"); snap.Running != 1 {
			t.Fatalf("running after queue timeouts = %d, want 1", snap.Running)
		}
		hold.Release()
		waitPoolIdle(t, s, "timeout-pool", 2*time.Second)
	})

	t.Run("已知无可用后端直接返回ErrNoAvailableBackend不误排队", func(t *testing.T) {
		s := newTestScheduler(t, Config{
			Instances: []InstanceConfig{{ID: "down-w1", Capacity: 4, Unavailable: true}},
			Pools:     []PoolConfig{{Name: "no-backend", Capacity: 4, QueueCapacity: 4, MaxQueueWait: 3 * time.Second, InstanceIDs: []string{"down-w1"}}},
		})
		if l, e := s.Submit(context.Background(), "no-backend", time.Now().Add(3*time.Second)); !errors.Is(e, ErrNoAvailableBackend) || l != nil {
			t.Fatalf("submit with no backend = (%v, %v), want ErrNoAvailableBackend", l, e)
		}
		if snap, _ := s.PoolSnapshot("no-backend"); snap.Queued != 0 || snap.Running != 0 {
			t.Fatalf("snapshot = %+v, want queued=0 running=0", snap)
		}
	})

	t.Run("C1-T12_Close唤醒等待者_拒绝新提交且在途任务关闭后安全释放", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools:     []PoolConfig{{Name: "close-pool", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"w1"}}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		dl := time.Now().Add(5 * time.Second)
		inFlight, err := s.Submit(context.Background(), "close-pool", dl)
		if err != nil {
			t.Fatalf("in-flight submit: %v", err)
		}
		chW1 := submitAsync(s, context.Background(), "close-pool", dl)
		waitPoolQueued(t, s, "close-pool", 1, 2*time.Second)
		chW2 := submitAsync(s, context.Background(), "close-pool", dl)
		waitPoolQueued(t, s, "close-pool", 2, 2*time.Second)

		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		for name, ch := range map[string]<-chan submitResult{"w1": chW1, "w2": chW2} {
			if r := waitSubmitResult(t, name, ch, 2*time.Second); !errors.Is(r.err, ErrClosed) || r.lease != nil {
				t.Fatalf("%s after Close = (%v, %v), want ErrClosed", name, r.lease, r.err)
			}
		}
		if l, e := s.Submit(context.Background(), "close-pool", dl); !errors.Is(e, ErrClosed) || l != nil {
			t.Fatalf("new submit after Close = (%v, %v), want ErrClosed", l, e)
		}

		inFlight.Release()
		pSnap, _ := s.PoolSnapshot("close-pool")
		iSnap, _ := s.InstanceSnapshot("w1")
		if pSnap.Running != 0 || pSnap.Queued != 0 || !pSnap.Closed || iSnap.LocalReserved != 0 {
			t.Fatalf("post-close snapshots = (pool=%+v inst=%+v)", pSnap, iSnap)
		}
	})
}

func TestSchedulerP1_01FreshClockChecksAtDispatchAndBudgetClassification(t *testing.T) {
	// C1-01 回归：验证直接准入、同轮/跨轮队列派发、批量派发与定时器重设均按最新时间核对，
	// 绝不复用调度事件早期的过期 now 快照，且双预算均到期时按先到期预算一致归类。
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	t.Run("直接准入前时钟到达总截止返回ErrRequestTimeout且不占名额", func(t *testing.T) {
		var mu sync.Mutex
		cur := base
		var calls atomic.Int32
		s := newTestScheduler(t, Config{
			Now: func() time.Time {
				// Submit 入口(1)在期限内，handleSubmit 直接准入边界(2)跃进至总截止时刻。
				mu.Lock()
				defer mu.Unlock()
				if calls.Add(1) >= 2 {
					cur = base.Add(time.Second)
				}
				return cur
			},
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools:     []PoolConfig{{Name: "direct-check", Capacity: 1, QueueCapacity: 1, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"w1"}}},
		})

		lease, err := s.Submit(context.Background(), "direct-check", base.Add(time.Second))
		if lease != nil {
			lease.Release()
		}
		if !errors.Is(err, ErrRequestTimeout) {
			t.Fatalf("direct admit at expired boundary = (%v, %v), want ErrRequestTimeout", lease, err)
		}
		waitPoolIdle(t, s, "direct-check", 2*time.Second)
		if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
			t.Fatalf("LocalReserved = %d, want 0", is.LocalReserved)
		}
	})

	t.Run("跨轮时钟推进2s且A释放绝不派发已超排队截止的B", func(t *testing.T) {
		var mu sync.Mutex
		cur := base
		s := newTestScheduler(t, Config{
			Now:       func() time.Time { mu.Lock(); defer mu.Unlock(); return cur },
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools:     []PoolConfig{{Name: "cross-turn-stale", Capacity: 1, QueueCapacity: 1, MaxQueueWait: time.Second, InstanceIDs: []string{"w1"}}},
		})

		holdA, err := s.Submit(context.Background(), "cross-turn-stale", base.Add(10*time.Second))
		if err != nil {
			t.Fatalf("submit A: %v", err)
		}
		chB := submitAsync(s, context.Background(), "cross-turn-stale", base.Add(10*time.Second))
		waitPoolQueued(t, s, "cross-turn-stale", 1, 2*time.Second)

		mu.Lock()
		cur = base.Add(2 * time.Second)
		mu.Unlock()
		holdA.Release()

		resB := waitSubmitResult(t, "expired-b-on-release", chB, 2*time.Second)
		if resB.lease != nil {
			resB.lease.Release()
		}
		if !errors.Is(resB.err, ErrQueueTimeout) {
			t.Fatalf("expired B after 2s jump = (%v, %v), want ErrQueueTimeout", resB.lease, resB.err)
		}
		waitPoolIdle(t, s, "cross-turn-stale", 2*time.Second)
		if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
			t.Fatalf("LocalReserved = %d, want 0", is.LocalReserved)
		}
	})

	t.Run("批量派发期间时钟跃过第二队首截止仅派发第一队首", func(t *testing.T) {
		var (
			mu          sync.Mutex
			cur         = base
			batchActive bool
			batchCalls  int
		)
		s := newTestScheduler(t, Config{
			Now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				if batchActive {
					batchCalls++
					if batchCalls == 1 {
						cur = base.Add(500 * time.Millisecond)
					} else {
						cur = base.Add(2 * time.Second)
					}
				}
				return cur
			},
			Instances: []InstanceConfig{{ID: "w2", Capacity: 2}},
			Pools:     []PoolConfig{{Name: "batch", Capacity: 2, QueueCapacity: 2, MaxQueueWait: time.Second, InstanceIDs: []string{"w2"}}},
		})

		dl := base.Add(10 * time.Second)
		h1, err := s.Submit(context.Background(), "batch", dl)
		if err != nil {
			t.Fatalf("hold 1: %v", err)
		}
		h2, err := s.Submit(context.Background(), "batch", dl)
		if err != nil {
			h1.Release()
			t.Fatalf("hold 2: %v", err)
		}

		ch1 := submitAsync(s, context.Background(), "batch", dl)
		waitPoolQueued(t, s, "batch", 1, 2*time.Second)
		ch2 := submitAsync(s, context.Background(), "batch", dl)
		waitPoolQueued(t, s, "batch", 2, 2*time.Second)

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
			t.Fatalf("batch W2 = (%v, %v), want ErrQueueTimeout", r2.lease, r2.err)
		}

		if pSnap, _ := s.PoolSnapshot("batch"); pSnap.Running != 1 || pSnap.Queued != 0 {
			r1.lease.Release()
			t.Fatalf("pool snapshot after batch = %+v, want Running=1 Queued=0", pSnap)
		}
		r1.lease.Release()
		waitPoolIdle(t, s, "batch", 2*time.Second)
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
			{name: "排队先到期_1s_早于总预算_1.5s", maxQueueWait: time.Second, reqOffset: 1500 * time.Millisecond, jumpTo: 2 * time.Second, wantErr: ErrQueueTimeout},
			{name: "总预算先到期_1s_早于排队_2s", maxQueueWait: 2 * time.Second, reqOffset: time.Second, jumpTo: 2 * time.Second, wantErr: ErrRequestTimeout},
			{name: "双预算同时到期_1s_归类总超时", maxQueueWait: time.Second, reqOffset: time.Second, jumpTo: 2 * time.Second, wantErr: ErrRequestTimeout},
			{name: "双预算均到期但客户端取消优先", maxQueueWait: time.Second, reqOffset: 1500 * time.Millisecond, jumpTo: 2 * time.Second, cancelClient: true, wantErr: context.Canceled},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var mu sync.Mutex
				cur := base
				s := newTestScheduler(t, Config{
					Now:   func() time.Time { mu.Lock(); defer mu.Unlock(); return cur },
					Pools: []PoolConfig{{Name: "classify", Capacity: 1, QueueCapacity: 1, MaxQueueWait: tc.maxQueueWait, Direct: true}},
				})

				hold, err := s.Submit(context.Background(), "classify", base.Add(10*time.Second))
				if err != nil {
					t.Fatalf("hold: %v", err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				ch := submitAsync(s, ctx, "classify", base.Add(tc.reqOffset))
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
					t.Fatalf("%s: got (%v, %v), want %v", tc.name, res.lease, res.err, tc.wantErr)
				}
				waitPoolIdle(t, s, "classify", 2*time.Second)
			})
		}
	})

	t.Run("定时器重设按最新时间计算而非复用入队旧快照", func(t *testing.T) {
		// 使用纯粹无重入时钟：仅在收到入队通知（EnqueueEvents）后把时钟推进至 10s，
		// 验证 armTimer / 下一轮调度基于最新时间立即淘汰，绝不白等 10s。
		var (
			mu    sync.Mutex
			cur   = base
			armed bool
			reads int
		)
		s := newTestScheduler(t, Config{
			Now: func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				if armed {
					reads++
					// Submit 入口(1) + handleSubmit tryReserveFor(2) + enqNow(3) +
					// dispatchFront tryReserveFor(4) + evictInactive(5) 仍在 T0，
					// 第 6 次（armTimer 读取最新时间）跃进 10s -> d=0 立即触发定时器淘汰。
					if reads >= 6 {
						cur = base.Add(10 * time.Second)
					}
				}
				return cur
			},
			Pools: []PoolConfig{{Name: "fresh-timer", Capacity: 1, QueueCapacity: 1, MaxQueueWait: 10 * time.Second, Direct: true}},
		})

		hold, err := s.Submit(context.Background(), "fresh-timer", base.Add(30*time.Second))
		if err != nil {
			t.Fatalf("hold: %v", err)
		}
		defer hold.Release()

		mu.Lock()
		armed = true
		mu.Unlock()
		start := time.Now()
		l, e := s.Submit(context.Background(), "fresh-timer", base.Add(30*time.Second))
		if l != nil {
			l.Release()
		}
		if !errors.Is(e, ErrQueueTimeout) || time.Since(start) > time.Second {
			t.Fatalf("fresh-timer = (%v, %v, %v), want immediate ErrQueueTimeout", l, e, time.Since(start))
		}
	})
}

func TestSchedulerP1_02UnconsumedEnqueueEventsNeverBlockCoreOperations(t *testing.T) {
	// C1-02 回归：即使观测端完全不消费 EnqueueEvents（无缓冲通道或已满缓冲通道），
	// 调度核心仍可正常完成入队、容量释放、客户端取消与 Close() 退出。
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
			s, err := New(Config{
				EnqueueEvents: tc.makeChan(),
				Instances:     []InstanceConfig{{ID: "w1", Capacity: 1}},
				Pools:         []PoolConfig{{Name: "nonblock-obs", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"w1"}}},
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			dl := time.Now().Add(5 * time.Second)
			holdA, err := s.Submit(context.Background(), "nonblock-obs", dl)
			if err != nil {
				t.Fatalf("submit A: %v", err)
			}

			ctxB, cancelB := context.WithCancel(context.Background())
			chB := submitAsync(s, ctxB, "nonblock-obs", dl)
			waitPoolQueued(t, s, "nonblock-obs", 1, 2*time.Second)
			chC := submitAsync(s, context.Background(), "nonblock-obs", dl)
			waitPoolQueued(t, s, "nonblock-obs", 2, 2*time.Second)

			cancelB()
			if rB := waitSubmitResult(t, "cancel-B", chB, 500*time.Millisecond); rB.lease != nil || !errors.Is(rB.err, context.Canceled) {
				if rB.lease != nil {
					rB.lease.Release()
				}
				t.Fatalf("canceled B = (%v, %v), want context.Canceled", rB.lease, rB.err)
			}

			holdA.Release()
			rC := waitSubmitResult(t, "dispatch-C", chC, 500*time.Millisecond)
			if rC.err != nil || rC.lease == nil {
				t.Fatalf("dispatched C = (%v, %v), want valid lease", rC.lease, rC.err)
			}

			chD := submitAsync(s, context.Background(), "nonblock-obs", dl)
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

			if rD := waitSubmitResult(t, "closed-D", chD, 500*time.Millisecond); rD.lease != nil || !errors.Is(rD.err, ErrClosed) {
				t.Fatalf("closed D = (%v, %v), want ErrClosed", rD.lease, rD.err)
			}

			rC.lease.Release()
			if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
				t.Fatalf("final LocalReserved = %d, want 0", is.LocalReserved)
			}
		})
	}

	t.Run("SubmitWithEnqueueNotify调用方回调阻塞不影响调度循环释放与Close", func(t *testing.T) {
		s, err := New(Config{
			Instances: []InstanceConfig{{ID: "w1", Capacity: 1}},
			Pools:     []PoolConfig{{Name: "notify-block", Capacity: 1, QueueCapacity: 2, MaxQueueWait: 5 * time.Second, InstanceIDs: []string{"w1"}}},
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		dl := time.Now().Add(5 * time.Second)
		holdA, err := s.Submit(context.Background(), "notify-block", dl)
		if err != nil {
			t.Fatalf("submit A: %v", err)
		}

		onEnqEntered, onEnqRelease := make(chan struct{}), make(chan struct{})
		var relOnce sync.Once
		unblockEnq := func() { relOnce.Do(func() { close(onEnqRelease) }) }
		defer unblockEnq()

		chB := make(chan submitResult, 1)
		go func() {
			l, e := s.SubmitWithEnqueueNotify(context.Background(), "notify-block", dl, func(int) {
				close(onEnqEntered)
				<-onEnqRelease
			})
			chB <- submitResult{lease: l, err: e}
		}()
		select {
		case <-onEnqEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("onEnqueued was not invoked on caller goroutine")
		}

		// B 的 onEnqueued 正阻塞在其调用方协程上，但调度循环完全不受阻塞：
		// 1. 兄弟请求 C 仍能正常入队并在 A 释放时推进或取消；
		// 2. Scheduler.Close() 在不放行 onEnqRelease 的情况下立即返回。
		ctxC, cancelC := context.WithCancel(context.Background())
		chC := submitAsync(s, ctxC, "notify-block", dl)
		waitPoolQueued(t, s, "notify-block", 2, 2*time.Second)

		cancelC()
		if rC := waitSubmitResult(t, "cancel-sibling-C", chC, 500*time.Millisecond); !errors.Is(rC.err, context.Canceled) {
			t.Fatalf("sibling C cancel = (%v, %v), want context.Canceled", rC.lease, rC.err)
		}

		closeDone := make(chan error, 1)
		go func() { closeDone <- s.Close() }()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close err: %v", err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("Scheduler.Close() blocked while caller onEnqueued stalled")
		}

		holdA.Release()
		if is, _ := s.InstanceSnapshot("w1"); is.LocalReserved != 0 {
			t.Fatalf("final LocalReserved = %d, want 0", is.LocalReserved)
		}
		// 放行调用方回调，确认 B 退出并返回 ErrClosed（不遗留测试协程）。
		unblockEnq()
		if rB := waitSubmitResult(t, "closed-B-after-unblock", chB, 500*time.Millisecond); rB.lease != nil || !errors.Is(rB.err, ErrClosed) {
			t.Fatalf("B after unblock = (%v, %v), want ErrClosed", rB.lease, rB.err)
		}
	})
}

func TestSchedulerC1_01CriticalSectionRechecksDeadlineAndCancel(t *testing.T) {
	// 第二轮 C1-01 白盒回归：固定“启动派发前先持有 capMu，锁等待期间推进时钟或取消，
	// 放开 capMu 后在临界区内紧邻容量变更复核时间与取消状态”，覆盖 direct 远程池、
	// 本地实例池、排队派发与直接准入，确保绝不颁发过期 Lease 且 running / local_reserved 零递增。
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name         string
		direct       bool
		directAdmit  bool
		reqOffset    time.Duration
		waitOffset   time.Duration
		cappedByReq  bool
		advanceTo    time.Duration
		cancelClient bool
		wantErr      error
	}{
		{name: "远程池_等待锁期间排队超时", direct: true, reqOffset: time.Minute, waitOffset: time.Second, advanceTo: 2 * time.Second, wantErr: ErrQueueTimeout},
		{name: "本地池_等待锁期间排队超时", direct: false, reqOffset: time.Minute, waitOffset: time.Second, advanceTo: 2 * time.Second, wantErr: ErrQueueTimeout},
		{name: "本地池_等待锁期间双预算均到期且排队先到期", direct: false, reqOffset: 1500 * time.Millisecond, waitOffset: time.Second, advanceTo: 2 * time.Second, wantErr: ErrQueueTimeout},
		{name: "远程池_等待锁期间总预算先到期", direct: true, reqOffset: time.Second, waitOffset: time.Second, cappedByReq: true, advanceTo: 2 * time.Second, wantErr: ErrRequestTimeout},
		{name: "本地池_等待锁期间客户端取消", direct: false, reqOffset: time.Minute, waitOffset: time.Minute, cancelClient: true, wantErr: context.Canceled},
		{name: "本地池_直接准入等待锁期间总超时", direct: false, directAdmit: true, reqOffset: time.Second, advanceTo: 2 * time.Second, wantErr: ErrRequestTimeout},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			cur := base
			s := &Scheduler{
				instances: map[string]*instanceAccount{},
				pools:     map[string]*poolState{},
				now:       func() time.Time { mu.Lock(); defer mu.Unlock(); return cur },
			}
			var inst *instanceAccount
			p := &poolState{
				sched:        s,
				name:         "r2-lock-window",
				capacity:     1,
				queueCap:     1,
				maxQueueWait: time.Second,
				direct:       tc.direct,
			}
			if !tc.direct {
				inst = &instanceAccount{id: "w1", capacity: 1, available: true, pools: []*poolState{p}}
				p.instances = []*instanceAccount{inst}
				s.instances["w1"] = inst
			}
			s.pools[p.name] = p

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w := &waiter{
				ctx:         ctx,
				reqDeadline: base.Add(tc.reqOffset),
				resultCh:    make(chan acquireResult, 1),
			}
			if !tc.directAdmit {
				w.waitDeadline = base.Add(tc.waitOffset)
				w.cappedByReq = tc.cappedByReq
				p.waiters = []*waiter{w}
				p.queued = 1
			}

			// 先锁住 capMu，启动 dispatchFront / handleSubmit 使其阻塞在 capMu 入口；
			// 在释放 capMu 前推进时钟或取消上下文，放开锁后临界区内必须立即拒绝且零容量变更。
			s.capMu.Lock()
			done := make(chan struct{})
			go func() {
				defer close(done)
				if tc.directAdmit {
					p.handleSubmit(w)
				} else {
					p.dispatchFront()
				}
			}()
			time.Sleep(5 * time.Millisecond)

			if tc.advanceTo > 0 {
				mu.Lock()
				cur = base.Add(tc.advanceTo)
				mu.Unlock()
			}
			if tc.cancelClient {
				cancel()
			}
			s.capMu.Unlock()

			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("dispatch did not complete after capMu unlock")
			}

			res := <-w.resultCh
			if res.lease != nil {
				res.lease.Release()
			}
			if res.lease != nil || !errors.Is(res.err, tc.wantErr) {
				t.Fatalf("got (lease=%v, err=%v), want (false, %v)", res.lease != nil, res.err, tc.wantErr)
			}
			if p.running != 0 || p.queued != 0 {
				t.Fatalf("pool state = (running=%d queued=%d), want (0, 0)", p.running, p.queued)
			}
			if inst != nil && inst.localReserved != 0 {
				t.Fatalf("inst.localReserved = %d, want 0", inst.localReserved)
			}
		})
	}
}
