package worker

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewAdmissionValidationAndConstantMemory(t *testing.T) {
	// 验证非正数或超过 int32 上限的容量被拒绝；math.MaxInt32 合法且不会按容量预分配等比例内存。
	if _, err := NewAdmission(0); err == nil {
		t.Fatal("NewAdmission(0) expected error, got nil")
	}
	if _, err := NewAdmission(-3); err == nil {
		t.Fatal("NewAdmission(-3) expected error, got nil")
	}
	if math.MaxInt > math.MaxInt32 {
		if _, err := NewAdmission(math.MaxInt32 + 1); err == nil {
			t.Fatal("NewAdmission(math.MaxInt32+1) expected error, got nil")
		}
	}

	adm, err := NewAdmission(math.MaxInt32)
	if err != nil {
		t.Fatalf("NewAdmission(math.MaxInt32) unexpected error: %v", err)
	}
	snap := adm.Snapshot()
	if snap.MaxConcurrency != math.MaxInt32 || snap.ActiveRequests != 0 || !snap.AcceptingRequests || snap.Draining {
		t.Fatalf("unexpected initial snapshot: %+v", snap)
	}
}

func TestAdmissionBasicLifecycleAndSaturatedAccepting(t *testing.T) {
	// 触发条件：容量为 3，依次获取全部 3 个名额后尝试获取第 4 个，随后释放 1 个再重新获取。
	// 可观察结果：
	//   - 满载时第 4 次立即返回 ErrCapacityFull，不阻塞且不改变 active_requests；
	//   - 满载时 accepting_requests 仍为 true；
	//   - 释放 1 个名额后可立即重新获取；重复调用同一 release 不会导致计数变负；
	//   - 全部释放后 active_requests 归零。
	adm, err := NewAdmission(3)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}

	releases := make([]func(), 0, 3)
	for i := 1; i <= 3; i++ {
		rel, err := adm.Acquire()
		if err != nil {
			t.Fatalf("Acquire #%d unexpected error: %v", i, err)
		}
		releases = append(releases, rel)
		snap := adm.Snapshot()
		if snap.ActiveRequests != int32(i) {
			t.Fatalf("after Acquire #%d: active = %d, want %d", i, snap.ActiveRequests, i)
		}
		if !snap.AcceptingRequests {
			t.Fatalf("after Acquire #%d: accepting_requests = false, want true", i)
		}
	}

	// 满载后第 4 次获取必须立即返回 ErrCapacityFull，且不改变 active 与 accepting。
	if rel, err := adm.Acquire(); !errors.Is(err, ErrCapacityFull) || rel != nil {
		t.Fatalf("Acquire on full = (rel!=nil:%v, %v), want (false, ErrCapacityFull)", rel != nil, err)
	}
	snap := adm.Snapshot()
	if snap.ActiveRequests != 3 || !snap.AcceptingRequests {
		t.Fatalf("snapshot after rejected acquire = %+v, want active=3 accepting=true", snap)
	}

	// 释放一个名额并验证重复调用同一个 release 幂等安全。
	releases[0]()
	releases[0]()
	if got := adm.Snapshot().ActiveRequests; got != 2 {
		t.Fatalf("active after double release of same slot = %d, want 2", got)
	}

	// 释放一个名额后应立即允许再次准入。
	rel4, err := adm.Acquire()
	if err != nil {
		t.Fatalf("Acquire after release unexpected error: %v", err)
	}
	if got := adm.Snapshot().ActiveRequests; got != 3 {
		t.Fatalf("active after re-acquire = %d, want 3", got)
	}

	rel4()
	releases[1]()
	releases[2]()
	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("active after all released = %d, want 0", got)
	}
}

func TestAdmissionConcurrentLastSlotCompetition(t *testing.T) {
	// 并发测试使用 start 起跑屏障与 loserCh / winnerEntered 同步信号固定执行顺序：
	// 先占满前 3 个名额，再让 64 个协程同时争抢最后 1 个名额；
	// 必须等 1 个胜出者拿到名额且其余 63 个竞争者全部在满载期间被立即拒绝后，才放行胜出者释放名额，
	// 避免过早释放导致后续才调度到的协程再次拿到空出的第 4 个名额。
	adm, err := NewAdmission(4)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}

	baseReleases := make([]func(), 3)
	for i := range baseReleases {
		rel, err := adm.Acquire()
		if err != nil {
			t.Fatalf("base Acquire #%d: %v", i, err)
		}
		baseReleases[i] = rel
	}

	const competitors = 64
	start := make(chan struct{})
	releaseWinner := make(chan struct{})
	winnerEntered := make(chan struct{}, competitors)
	loserDone := make(chan error, competitors)

	var wins atomic.Int32
	var fullRejects atomic.Int32
	var unexpectedErrs atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < competitors; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rel, err := adm.Acquire()
			if err == nil {
				wins.Add(1)
				winnerEntered <- struct{}{}
				<-releaseWinner
				rel()
				return
			}
			if errors.Is(err, ErrCapacityFull) {
				fullRejects.Add(1)
			} else {
				unexpectedErrs.Add(1)
			}
			loserDone <- err
		}()
	}

	close(start)

	select {
	case <-winnerEntered:
	case <-time.After(3 * time.Second):
		close(releaseWinner)
		wg.Wait()
		t.Fatal("timed out waiting for a competitor to win the last slot")
	}

	// 等待其余 63 个竞争者在满载状态下全部非阻塞返回拒绝结果。
	for i := 0; i < competitors-1; i++ {
		select {
		case err := <-loserDone:
			if !errors.Is(err, ErrCapacityFull) {
				close(releaseWinner)
				wg.Wait()
				t.Fatalf("competitor #%d got error %v, want ErrCapacityFull", i+1, err)
			}
		case <-time.After(3 * time.Second):
			close(releaseWinner)
			wg.Wait()
			t.Fatalf("timed out waiting for competitor rejection %d/%d", i+1, competitors-1)
		}
	}

	if snap := adm.Snapshot(); snap.ActiveRequests != 4 || !snap.AcceptingRequests {
		close(releaseWinner)
		wg.Wait()
		t.Fatalf("snapshot with last slot held = %+v, want active=4 accepting=true", snap)
	}

	close(releaseWinner)
	wg.Wait()

	for _, rel := range baseReleases {
		rel()
	}

	if wins.Load() != 1 || fullRejects.Load() != competitors-1 || unexpectedErrs.Load() != 0 {
		t.Fatalf("wins=%d fullRejects=%d unexpected=%d, want 1/%d/0",
			wins.Load(), fullRejects.Load(), unexpectedErrs.Load(), competitors-1)
	}
	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("final active = %d, want 0", got)
	}
}

func TestAdmissionConcurrentPeakNeverExceedsCapacity(t *testing.T) {
	// 并发测试：100 个协程同时争抢容量 4，获准的 4 个协程保持在途直到其余 96 个全部收到 ErrCapacityFull，
	// 从而确定性验证：
	//   1. 实际并发峰值严格 == 4 且绝不超过上限；
	//   2. 满载时 96 个竞争者均无需等待任何在途任务完成即立即被拒绝；
	//   3. 全部结束后 active 归零。
	const (
		capacity   = 4
		goroutines = 100
	)
	adm, err := NewAdmission(capacity)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}

	start := make(chan struct{})
	entered := make(chan struct{}, goroutines)
	rejectedCh := make(chan error, goroutines)
	releaseAll := make(chan struct{})

	var inFlight atomic.Int32
	var peak atomic.Int32
	var admitted atomic.Int32
	var rejected atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rel, err := adm.Acquire()
			if err != nil {
				if errors.Is(err, ErrCapacityFull) {
					rejected.Add(1)
				}
				rejectedCh <- err
				return
			}
			defer rel()

			admitted.Add(1)
			cur := inFlight.Add(1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			entered <- struct{}{}
			<-releaseAll
			inFlight.Add(-1)
		}()
	}

	close(start)

	for i := 0; i < capacity; i++ {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			close(releaseAll)
			wg.Wait()
			t.Fatalf("timed out waiting for slot %d/%d to enter", i+1, capacity)
		}
	}

	// 在 4 个在途任务尚未释放前，其余 96 个协程必须全部立即返回 ErrCapacityFull。
	for i := 0; i < goroutines-capacity; i++ {
		select {
		case err := <-rejectedCh:
			if !errors.Is(err, ErrCapacityFull) {
				close(releaseAll)
				wg.Wait()
				t.Fatalf("rejected goroutine got %v, want ErrCapacityFull", err)
			}
		case <-time.After(3 * time.Second):
			close(releaseAll)
			wg.Wait()
			t.Fatalf("timed out waiting for immediate rejection %d/%d", i+1, goroutines-capacity)
		}
	}

	close(releaseAll)
	wg.Wait()

	if peak.Load() != capacity {
		t.Fatalf("observed peak = %d, want %d", peak.Load(), capacity)
	}
	if admitted.Load() != capacity || rejected.Load() != goroutines-capacity {
		t.Fatalf("admitted=%d rejected=%d, want %d/%d", admitted.Load(), rejected.Load(), capacity, goroutines-capacity)
	}
	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("final active = %d, want 0", got)
	}
}

func TestAdmissionDrainRejectsNewAndWaitsForInFlight(t *testing.T) {
	// 触发条件：已有 2 个在途任务时调用 BeginDrain。
	// 可观察结果：
	//   - accepting_requests 立即变为 false，draining 变为 true；
	//   - 新 Acquire 立即返回 ErrDraining（即使仍有空闲容量）；
	//   - WaitDrained 在全部已有任务释放前保持阻塞，释放完毕后立即返回 nil 且 active == 0。
	adm, err := NewAdmission(4)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}

	rel1, err := adm.Acquire()
	if err != nil {
		t.Fatalf("Acquire #1: %v", err)
	}
	rel2, err := adm.Acquire()
	if err != nil {
		t.Fatalf("Acquire #2: %v", err)
	}

	adm.BeginDrain()
	adm.BeginDrain() // 验证幂等

	snap := adm.Snapshot()
	if snap.AcceptingRequests || !snap.Draining || snap.ActiveRequests != 2 {
		t.Fatalf("snapshot after BeginDrain = %+v, want accepting=false draining=true active=2", snap)
	}

	if rel, err := adm.Acquire(); !errors.Is(err, ErrDraining) || rel != nil {
		t.Fatalf("Acquire during drain = (rel!=nil:%v, %v), want (false, ErrDraining)", rel != nil, err)
	}

	drainedDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		drainedDone <- adm.WaitDrained(ctx)
	}()

	rel1()
	select {
	case err := <-drainedDone:
		t.Fatalf("WaitDrained returned prematurely with 1 task still active: %v", err)
	default:
	}

	rel2()
	select {
	case err := <-drainedDone:
		if err != nil {
			t.Fatalf("WaitDrained returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WaitDrained after all slots released")
	}

	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("final active = %d, want 0", got)
	}
}

func TestAdmissionDrainWhenIdleReturnsImmediately(t *testing.T) {
	// 触发条件：空闲状态下调用 BeginDrain。
	// 可观察结果：WaitDrained 立即返回 nil，无需等待释放事件。
	adm, err := NewAdmission(2)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	adm.BeginDrain()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := adm.WaitDrained(ctx); err != nil {
		t.Fatalf("WaitDrained on idle admission = %v, want nil", err)
	}
}
