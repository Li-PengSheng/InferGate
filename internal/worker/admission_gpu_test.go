package worker

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Li-PengSheng/InferGate/internal/gpuguard"
)

func TestAdmissionGPUGuardStatesInFlightAndDraining(t *testing.T) {
	// D1-T11, D1-T12, D1-T14：
	//   - 未取得首样本（STALE）返回 ErrGPUStale，accepting=false，active=0；
	//   - 正常样本后可准入，瞬时满载返回 ErrCapacityFull 且 accepting=true；
	//   - 显存升至 91%（PAUSED）后：已在途请求继续持有并正常释放，新请求立即返回 ErrGPUGuard，accepting=false；
	//   - BeginDrain 后即使显存恢复至 80%（OK），accepting 仍必须保持 false 且 Acquire 返回 ErrDraining。
	now := time.Unix(1700000000, 0).UTC()
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	guard := gpuguard.NewGuard(gpuguard.WithClock(clock))
	adm, err := NewAdmission(2, WithGPUGuard(guard))
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}

	// 1. 尚无首样本：STALE 拒绝且 accepting=false。
	if rel, err := adm.Acquire(); !errors.Is(err, ErrGPUStale) || rel != nil {
		t.Fatalf("Acquire before first sample = (%v, %v), want (nil, ErrGPUStale)", rel != nil, err)
	}
	snap := adm.Snapshot()
	if snap.AcceptingRequests || snap.ActiveRequests != 0 || snap.GPU.State != gpuguard.StateStale {
		t.Fatalf("initial stale snapshot = %+v", snap)
	}

	// 2. 合法 80% 样本：恢复 OK，占满 2 个名额后区分满载与 GPU 暂停。
	if err := guard.RecordSample(gpuguard.Sample{UsedBytes: 800, TotalBytes: 1000}); err != nil {
		t.Fatalf("RecordSample(80%%): %v", err)
	}
	rel1, err := adm.Acquire()
	if err != nil {
		t.Fatalf("Acquire #1: %v", err)
	}
	rel2, err := adm.Acquire()
	if err != nil {
		t.Fatalf("Acquire #2: %v", err)
	}
	if _, err := adm.Acquire(); !errors.Is(err, ErrCapacityFull) {
		t.Fatalf("Acquire #3 when full = %v, want ErrCapacityFull", err)
	}
	snap = adm.Snapshot()
	if !snap.AcceptingRequests || snap.ActiveRequests != 2 || snap.GPU.State != gpuguard.StateOK {
		t.Fatalf("saturated OK snapshot = %+v, want accepting=true active=2 OK", snap)
	}

	// 3. 显存升至 91%（PAUSED）：在途 2 个请求不受影响，释放 1 个后新请求仍被 GPU_GUARD 拒绝。
	advance(time.Second)
	if err := guard.RecordSample(gpuguard.Sample{UsedBytes: 910, TotalBytes: 1000}); err != nil {
		t.Fatalf("RecordSample(91%%): %v", err)
	}
	rel1()
	if got := adm.Snapshot().ActiveRequests; got != 1 {
		t.Fatalf("active after releasing 1 in-flight = %d, want 1", got)
	}
	if _, err := adm.Acquire(); !errors.Is(err, ErrGPUGuard) {
		t.Fatalf("Acquire when paused = %v, want ErrGPUGuard", err)
	}
	snap = adm.Snapshot()
	if snap.AcceptingRequests || snap.ActiveRequests != 1 || snap.GPU.State != gpuguard.StatePaused {
		t.Fatalf("paused snapshot = %+v, want accepting=false active=1 PAUSED", snap)
	}

	// 4. D1-T14：进入 draining 后即使 GPU 样本恢复至 80%（OK），绝不能把 Worker 重新设为 accepting=true。
	adm.BeginDrain()
	advance(time.Second)
	if err := guard.RecordSample(gpuguard.Sample{UsedBytes: 800, TotalBytes: 1000}); err != nil {
		t.Fatalf("RecordSample(80%% during drain): %v", err)
	}
	snap = adm.Snapshot()
	if snap.AcceptingRequests || !snap.Draining || snap.GPU.State != gpuguard.StateOK {
		t.Fatalf("draining + GPU OK snapshot = %+v, want accepting=false draining=true GPU=OK", snap)
	}
	if _, err := adm.Acquire(); !errors.Is(err, ErrDraining) {
		t.Fatalf("Acquire during drain after GPU recovery = %v, want ErrDraining", err)
	}

	rel2()
	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("final active = %d, want 0", got)
	}
}

func TestAdmissionConcurrentGPUGuardSamplingAndAcquireRace(t *testing.T) {
	// D1-T17：并发高频采样切换（OK/PAUSED/STALE）+ 并发准入/释放 + 并发 Snapshot，验证无竞态且不超并发硬上限。
	guard := gpuguard.NewGuard()
	adm, err := NewAdmission(4, WithGPUGuard(guard))
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var peak atomic.Int32
	var inFlight atomic.Int32

	// 采样写入协程。
	wg.Add(1)
	go func() {
		defer wg.Done()
		vals := []uint64{400, 910, 880, 850, 0}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				_ = guard.RecordSample(gpuguard.Sample{UsedBytes: vals[i%len(vals)], TotalBytes: 1000})
			}
		}
	}()

	// 准入/释放并发协程。
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					rel, err := adm.Acquire()
					if err != nil {
						continue
					}
					cur := inFlight.Add(1)
					for {
						prev := peak.Load()
						if cur <= prev || peak.CompareAndSwap(prev, cur) {
							break
						}
					}
					inFlight.Add(-1)
					rel()
				}
			}
		}()
	}

	// Snapshot 观测协程。
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					snap := adm.Snapshot()
					if snap.ActiveRequests < 0 || snap.ActiveRequests > snap.MaxConcurrency {
						t.Errorf("invalid active_requests in snapshot: %+v", snap)
					}
				}
			}
		}()
	}

	time.Sleep(40 * time.Millisecond)
	close(stop)
	wg.Wait()

	if peak.Load() > 4 {
		t.Fatalf("peak concurrent executions = %d, exceeded max 4", peak.Load())
	}
	if got := adm.Snapshot().ActiveRequests; got != 0 {
		t.Fatalf("active_requests after concurrent stress = %d, want 0", got)
	}
}
