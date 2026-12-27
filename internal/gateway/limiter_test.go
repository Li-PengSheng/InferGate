package gateway

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestHandlerLimiterNonBlockingAndConcurrent(t *testing.T) {
	if _, err := NewHandlerLimiter(0); err == nil {
		t.Fatal("NewHandlerLimiter(0) expected error, got nil")
	}
	if _, err := NewHandlerLimiter(-1); err == nil {
		t.Fatal("NewHandlerLimiter(-1) expected error, got nil")
	}

	lim, err := NewHandlerLimiter(3)
	if err != nil {
		t.Fatalf("NewHandlerLimiter(3): %v", err)
	}

	r1, ok := lim.TryAcquire()
	if !ok || r1 == nil {
		t.Fatal("first acquire should succeed")
	}
	r2, ok := lim.TryAcquire()
	if !ok || r2 == nil {
		t.Fatal("second acquire should succeed")
	}
	r3, ok := lim.TryAcquire()
	if !ok || r3 == nil {
		t.Fatal("third acquire should succeed")
	}
	if got := lim.Active(); got != 3 {
		t.Fatalf("Active() = %d, want 3", got)
	}

	// 满载立即拒绝，且不改变活跃计数。
	if r4, ok := lim.TryAcquire(); ok || r4 != nil {
		t.Fatal("fourth acquire should be rejected immediately")
	}
	if got := lim.Active(); got != 3 {
		t.Fatalf("Active() after reject = %d, want 3", got)
	}

	// 重复调用同一个 release 函数必须是幂等的，不能多减其他请求的名额。
	r1()
	r1()
	if got := lim.Active(); got != 2 {
		t.Fatalf("Active() after duplicate release = %d, want 2", got)
	}

	rNext, ok := lim.TryAcquire()
	if !ok || rNext == nil {
		t.Fatal("acquire after release should succeed")
	}
	r2()
	r3()
	rNext()
	if got := lim.Active(); got != 0 {
		t.Fatalf("Active() after all released = %d, want 0", got)
	}

	// 高并发竞争：100 个协程同时抢占上限为 4 的入口名额，峰值活跃数绝不超过 4。
	concLim, err := NewHandlerLimiter(4)
	if err != nil {
		t.Fatalf("NewHandlerLimiter(4): %v", err)
	}
	const workers = 100
	start := make(chan struct{})
	var wg sync.WaitGroup
	var peak atomic.Int32
	var inFlight atomic.Int32
	var admitted atomic.Int32

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rel, ok := concLim.TryAcquire()
			if !ok {
				return
			}
			admitted.Add(1)
			cur := inFlight.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			inFlight.Add(-1)
			rel()
		}()
	}

	close(start)
	wg.Wait()

	if peak.Load() > 4 {
		t.Fatalf("peak active handlers = %d, exceeded max 4", peak.Load())
	}
	if admitted.Load() == 0 {
		t.Fatal("expected at least one goroutine to be admitted")
	}
	if got := concLim.Active(); got != 0 {
		t.Fatalf("Active() after concurrent test = %d, want 0", got)
	}
}
