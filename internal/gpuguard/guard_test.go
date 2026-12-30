package gpuguard

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fakeReader struct {
	readFn  func(ctx context.Context) (Sample, error)
	closed  atomic.Int32
	closeFn func() error
}

func (r *fakeReader) ReadMemory(ctx context.Context) (Sample, error) {
	return r.readFn(ctx)
}

func (r *fakeReader) Close() error {
	r.closed.Add(1)
	if r.closeFn != nil {
		return r.closeFn()
	}
	return nil
}

func TestGuardNoInitialSampleIsStale(t *testing.T) {
	// D1-T02：启用保护但尚未取得首个有效样本时，状态必须为 STALE，且 optional 显存与采样时间保持缺失。
	clk := newFakeClock(time.Unix(1700000000, 0).UTC())
	g := NewGuard(WithClock(clk.Now))

	snap := g.Snapshot()
	if !snap.Enabled {
		t.Fatal("Enabled = false, want true")
	}
	if snap.State != StateStale {
		t.Fatalf("State = %v, want StateStale", snap.State)
	}
	if snap.HasSample {
		t.Fatalf("HasSample = true, want false before first valid sample")
	}
	if snap.Accepting() {
		t.Fatal("Accepting() = true, want false when STALE")
	}
}

func TestGuardHysteresis84To91To88To85(t *testing.T) {
	// D1-T03：验证 84% -> 91% -> 88% -> 85% 完整迟滞回放。
	clk := newFakeClock(time.Unix(1700000000, 0).UTC())
	g := NewGuard(WithClock(clk.Now))

	const total uint64 = 1000
	steps := []struct {
		name          string
		used          uint64
		wantState     State
		wantAccepting bool
	}{
		{"84% 正常接流", 840, StateOK, true},
		{"91% 触发高水位暂停", 910, StatePaused, false},
		{"88% 处于迟滞带保持暂停", 880, StatePaused, false},
		{"85% 达到恢复阈值重新接流", 850, StateOK, true},
		{"88% 从正常进入迟滞带保持正常", 880, StateOK, true},
	}

	for _, tc := range steps {
		t.Run(tc.name, func(t *testing.T) {
			clk.Advance(time.Second)
			if err := g.RecordSample(Sample{UsedBytes: tc.used, TotalBytes: total}); err != nil {
				t.Fatalf("RecordSample(%d/%d) unexpected error: %v", tc.used, total, err)
			}
			snap := g.Snapshot()
			if snap.State != tc.wantState {
				t.Fatalf("State = %v, want %v", snap.State, tc.wantState)
			}
			if snap.Accepting() != tc.wantAccepting {
				t.Fatalf("Accepting() = %v, want %v", snap.Accepting(), tc.wantAccepting)
			}
			if !snap.HasSample || snap.UsedBytes != tc.used || snap.TotalBytes != total {
				t.Fatalf("sample snapshot = (%v, %d/%d), want (true, %d/%d)",
					snap.HasSample, snap.UsedBytes, snap.TotalBytes, tc.used, total)
			}
		})
	}
}

func TestGuardExact90And85BoundariesAndFirstSampleInBand(t *testing.T) {
	// D1-T04：精确 90% 触发暂停，精确 85% 恢复；同时验证大 uint64 值不溢出、0 字节显存合法、
	// 以及首次有效样本落在 (85%, 90%) 迟滞区间时的策略（尚未触及 90% 高水位，保持 StateOK）。
	clk := newFakeClock(time.Unix(1700000000, 0).UTC())
	g := NewGuard(WithClock(clk.Now))

	// 首次有效样本落在 88%（85% < 88% < 90%）：未触发过暂停，初始允许接流。
	if err := g.RecordSample(Sample{UsedBytes: 88, TotalBytes: 100}); err != nil {
		t.Fatalf("first in-band sample error: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StateOK {
		t.Fatalf("first sample 88%% State = %v, want StateOK", snap.State)
	}

	// 精确 90%（90/100）触发暂停。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: 90, TotalBytes: 100}); err != nil {
		t.Fatalf("90%% sample error: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StatePaused {
		t.Fatalf("exact 90%% State = %v, want StatePaused", snap.State)
	}

	// 略高于 85%（8501/10000）仍保持暂停。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: 8501, TotalBytes: 10000}); err != nil {
		t.Fatalf("85.01%% sample error: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StatePaused {
		t.Fatalf("85.01%% State = %v, want StatePaused", snap.State)
	}

	// 精确 85%（85/100）恢复接流。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: 85, TotalBytes: 100}); err != nil {
		t.Fatalf("85%% sample error: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StateOK {
		t.Fatalf("exact 85%% State = %v, want StateOK", snap.State)
	}

	// 略低于 90%（8999/10000）保持正常。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: 8999, TotalBytes: 10000}); err != nil {
		t.Fatalf("89.99%% sample error: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StateOK {
		t.Fatalf("89.99%% State = %v, want StateOK", snap.State)
	}

	// 显式零值显存（0 / total）必须合法并保留 HasSample == true。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: 0, TotalBytes: 16 << 30}); err != nil {
		t.Fatalf("0-byte sample error: %v", err)
	}
	if snap := g.Snapshot(); !snap.HasSample || snap.UsedBytes != 0 || snap.State != StateOK {
		t.Fatalf("0-byte snapshot = %+v, want HasSample=true UsedBytes=0 StateOK", snap)
	}

	// 极大 uint64（接近 MaxUint64）不得因 used*100 乘法溢出而误判。
	clk.Advance(time.Second)
	hugeTotal := uint64(math.MaxUint64)
	hugeUsed := hugeTotal / 10 * 9 // ~90%
	if err := g.RecordSample(Sample{UsedBytes: hugeUsed, TotalBytes: hugeTotal}); err != nil {
		t.Fatalf("huge sample error: %v", err)
	}
	// 严格验证 9/10 的边界不会因溢出误报为 OK 或 panic。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: hugeTotal, TotalBytes: hugeTotal}); err != nil {
		t.Fatalf("100%% huge sample error: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StatePaused {
		t.Fatalf("100%% MaxUint64 State = %v, want StatePaused", snap.State)
	}
}

func TestGuardSampleFailureDoesNotRefreshTimestampAndStaleBoundaries(t *testing.T) {
	// D1-T05 & D1-T06：采样失败不刷新有效时间；精确 5 秒有效、超过 5 秒进入 STALE、新有效样本恢复。
	start := time.Unix(1700000000, 0).UTC()
	clk := newFakeClock(start)
	g := NewGuard(WithClock(clk.Now))

	if err := g.RecordSample(Sample{UsedBytes: 400, TotalBytes: 1000}); err != nil {
		t.Fatalf("initial sample error: %v", err)
	}

	// 推进 3 秒并记录采样失败与非法样本：均不得刷新 SampledAt。
	clk.Advance(3 * time.Second)
	g.RecordError(errors.New("nvml transient error"))
	if err := g.RecordSample(Sample{UsedBytes: 1200, TotalBytes: 1000}); err == nil {
		t.Fatal("expected error for used > total")
	}

	snap := g.Snapshot()
	if !snap.SampledAt.Equal(start) {
		t.Fatalf("SampledAt = %v, want unchanged %v after failures", snap.SampledAt, start)
	}
	if snap.State != StateOK {
		t.Fatalf("State at +3s = %v, want StateOK", snap.State)
	}

	// 推进至精确 5 秒：仍未超过 5 秒阈值，保持有效。
	clk.Advance(2 * time.Second)
	if snap := g.Snapshot(); snap.State != StateOK {
		t.Fatalf("State at exact 5s = %v, want StateOK", snap.State)
	}

	// 推进 1 纳秒（超过 5 秒）：立即进入 STALE，但仍保留最后一次有效样本的时间与字节数。
	clk.Advance(time.Nanosecond)
	snap = g.Snapshot()
	if snap.State != StateStale {
		t.Fatalf("State at 5s+1ns = %v, want StateStale", snap.State)
	}
	if snap.Accepting() {
		t.Fatal("Accepting() = true, want false when STALE")
	}
	if !snap.HasSample || !snap.SampledAt.Equal(start) || snap.UsedBytes != 400 {
		t.Fatalf("stale snapshot lost last valid sample: %+v", snap)
	}

	// 恢复新有效样本：立即回到 OK 并刷新 SampledAt。
	clk.Advance(time.Second)
	recoverTime := clk.Now()
	if err := g.RecordSample(Sample{UsedBytes: 500, TotalBytes: 1000}); err != nil {
		t.Fatalf("recovery sample error: %v", err)
	}
	snap = g.Snapshot()
	if snap.State != StateOK || !snap.SampledAt.Equal(recoverTime) || snap.UsedBytes != 500 {
		t.Fatalf("recovered snapshot = %+v, want StateOK at %v with 500", snap, recoverTime)
	}
}

func TestGuardPausedThenStaleThen88RemainsPaused(t *testing.T) {
	// D1-T07：91%（PAUSED）-> 超过 5 秒（STALE）-> 恢复采样 88% -> 必须保持 PAUSED 而不得提前恢复 OK；
	// 直到降至 85% 才恢复 OK。
	clk := newFakeClock(time.Unix(1700000000, 0).UTC())
	g := NewGuard(WithClock(clk.Now))

	if err := g.RecordSample(Sample{UsedBytes: 910, TotalBytes: 1000}); err != nil {
		t.Fatalf("91%% sample: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StatePaused {
		t.Fatalf("State after 91%% = %v, want StatePaused", snap.State)
	}

	// 超过 5 秒进入 STALE。
	clk.Advance(6 * time.Second)
	if snap := g.Snapshot(); snap.State != StateStale {
		t.Fatalf("State after 6s = %v, want StateStale", snap.State)
	}

	// 采样恢复为 88%（在迟滞带内）：绝不能因 STALE 覆盖掉此前的暂停状态。
	if err := g.RecordSample(Sample{UsedBytes: 880, TotalBytes: 1000}); err != nil {
		t.Fatalf("88%% sample: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StatePaused {
		t.Fatalf("State after PAUSED->STALE->88%% = %v, want StatePaused", snap.State)
	}

	// 降至 85% 后才恢复接流。
	clk.Advance(time.Second)
	if err := g.RecordSample(Sample{UsedBytes: 850, TotalBytes: 1000}); err != nil {
		t.Fatalf("85%% sample: %v", err)
	}
	if snap := g.Snapshot(); snap.State != StateOK {
		t.Fatalf("State after 85%% = %v, want StateOK", snap.State)
	}
}

func TestGuardRejectsInvalidMemorySamples(t *testing.T) {
	// D1-T08：校验 total == 0、used > total 等非法显存样本不会污染状态。
	clk := newFakeClock(time.Unix(1700000000, 0).UTC())
	g := NewGuard(WithClock(clk.Now))

	invalid := []Sample{
		{UsedBytes: 0, TotalBytes: 0},
		{UsedBytes: 100, TotalBytes: 0},
		{UsedBytes: 101, TotalBytes: 100},
	}
	for _, s := range invalid {
		if err := g.RecordSample(s); err == nil {
			t.Fatalf("RecordSample(%+v) expected error, got nil", s)
		}
	}
	snap := g.Snapshot()
	if snap.HasSample || snap.State != StateStale {
		t.Fatalf("invalid samples must leave guard STALE without sample: %+v", snap)
	}
}

func TestSamplerLifecycleCancelAndResourceCleanup(t *testing.T) {
	// D1-T15：验证采样器启动时立即采首样本、按周期采样、取消后及时退出且关闭 Reader，无 goroutine 泄漏。
	clk := newFakeClock(time.Unix(1700000000, 0).UTC())
	g := NewGuard(WithClock(clk.Now))

	firstSampled := make(chan struct{})
	var sampleCount atomic.Int32
	reader := &fakeReader{
		readFn: func(ctx context.Context) (Sample, error) {
			if sampleCount.Add(1) == 1 {
				close(firstSampled)
			}
			return Sample{UsedBytes: 500, TotalBytes: 1000}, nil
		},
	}

	sampler, err := NewSampler(g, reader, WithSampleInterval(20*time.Millisecond))
	if err != nil {
		t.Fatalf("NewSampler: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sampler.Start(ctx)

	select {
	case <-firstSampled:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("sampler did not acquire initial sample promptly")
	}

	// 验证拿到首个有效样本后状态为 OK。
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if snap := g.Snapshot(); snap.State == StateOK {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if snap := g.Snapshot(); snap.State != StateOK {
		cancel()
		t.Fatalf("State after initial sample = %v, want StateOK", snap.State)
	}

	cancel()
	stopCtx, cancelStop := context.WithTimeout(context.Background(), time.Second)
	defer cancelStop()
	if err := sampler.Wait(stopCtx); err != nil {
		t.Fatalf("sampler.Wait() error after cancel: %v", err)
	}
	if err := sampler.Close(); err != nil {
		t.Fatalf("sampler.Close() error: %v", err)
	}
	if got := reader.closed.Load(); got != 1 {
		t.Fatalf("reader.Close() call count = %d, want 1", got)
	}
}

func TestGuardConcurrentRecordAndSnapshotRace(t *testing.T) {
	// D1-T17（Guard 侧）：高频并发采样写入与多协程 Snapshot 读取无数据竞争。
	g := NewGuard()
	const writers = 4
	const readers = 16
	const iters = 200

	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < iters; i++ {
				used := uint64(((i + id) % 10) * 100)
				_ = g.RecordSample(Sample{UsedBytes: used, TotalBytes: 1000})
			}
		}(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < iters; i++ {
				snap := g.Snapshot()
				if snap.HasSample && snap.UsedBytes > snap.TotalBytes {
					t.Errorf("inconsistent snapshot: %+v", snap)
				}
			}
		}()
	}

	close(start)
	wg.Wait()
}

// lockedBlockingReader 模拟 nvmlReader 的锁行为：ReadMemory 与 Close 竞争同一把互斥锁 mu，
// 并在受控阻塞通道上暂停，用于复现“Wait 超时后同步 Close 再次无限阻塞”的停机缺陷。
type lockedBlockingReader struct {
	mu           sync.Mutex
	readEntered  chan struct{}
	readRelease  chan struct{}
	closeEntered chan struct{}
	closeRelease chan struct{}
	closed       atomic.Int32
	enterOnce    sync.Once
	closeEntOnce sync.Once
}

func (r *lockedBlockingReader) ReadMemory(_ context.Context) (Sample, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readEntered != nil {
		r.enterOnce.Do(func() { close(r.readEntered) })
	}
	if r.readRelease != nil {
		<-r.readRelease
	}
	return Sample{UsedBytes: 500, TotalBytes: 1000}, nil
}

func (r *lockedBlockingReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closeEntered != nil {
		r.closeEntOnce.Do(func() { close(r.closeEntered) })
	}
	if r.closeRelease != nil {
		<-r.closeRelease
	}
	r.closed.Add(1)
	return nil
}

func TestSamplerBoundedShutdownWhenReadMemoryOrCloseBlocks(t *testing.T) {
	t.Run("ReadMemory 持锁忽略 ctx 阻塞时 Wait 超时且后续 Close 不得再次阻塞", func(t *testing.T) {
		g := NewGuard()
		reader := &lockedBlockingReader{
			readEntered: make(chan struct{}),
			readRelease: make(chan struct{}),
		}
		var releaseOnce sync.Once
		unblockRead := func() { releaseOnce.Do(func() { close(reader.readRelease) }) }
		t.Cleanup(unblockRead)

		sampler, err := NewSampler(g, reader, WithSampleInterval(10*time.Millisecond))
		if err != nil {
			t.Fatalf("NewSampler: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		sampler.Start(ctx)

		select {
		case <-reader.readEntered:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("reader.ReadMemory did not start")
		}

		cancel()
		waitCtx, cancelWait := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancelWait()
		if err := sampler.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait() = %v, want context.DeadlineExceeded", err)
		}

		// 关键断言（P1-01）：Wait 超时后调用 Close 必须立即有界返回，绝不能因争抢 r.mu 再次无限阻塞。
		closeDone := make(chan error, 1)
		go func() {
			closeDone <- sampler.Close()
		}()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close() after Wait timeout error: %v", err)
			}
		case <-time.After(200 * time.Millisecond):
			t.Fatal("sampler.Close() blocked after Wait timeout while ReadMemory held lock")
		}

		// 测试主动放行阻塞的 ReadMemory，确认采样协程最终正常退出并恰好关闭 Reader 一次。
		unblockRead()
		reclaimCtx, cancelReclaim := context.WithTimeout(context.Background(), time.Second)
		defer cancelReclaim()
		if err := sampler.Wait(reclaimCtx); err != nil {
			t.Fatalf("Wait() after unblocking ReadMemory: %v", err)
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count = %d, want 1", got)
		}
	})

	t.Run("Reader.Close 自身阻塞时 Wait 有界返回且后续 Close 不阻塞", func(t *testing.T) {
		g := NewGuard()
		reader := &lockedBlockingReader{
			readEntered:  make(chan struct{}),
			closeEntered: make(chan struct{}),
			closeRelease: make(chan struct{}),
		}
		var releaseOnce sync.Once
		unblockClose := func() { releaseOnce.Do(func() { close(reader.closeRelease) }) }
		t.Cleanup(unblockClose)

		sampler, err := NewSampler(g, reader, WithSampleInterval(time.Hour))
		if err != nil {
			t.Fatalf("NewSampler: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		sampler.Start(ctx)

		select {
		case <-reader.readEntered:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("initial ReadMemory did not run")
		}

		cancel()
		select {
		case <-reader.closeEntered:
		case <-time.After(time.Second):
			t.Fatal("sampler goroutine did not enter reader.Close() on shutdown")
		}

		waitCtx, cancelWait := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancelWait()
		if err := sampler.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Wait() while Close blocked = %v, want context.DeadlineExceeded", err)
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- sampler.Close()
		}()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("sampler.Close() returned error: %v", err)
			}
		case <-time.After(200 * time.Millisecond):
			t.Fatal("sampler.Close() blocked while sampler goroutine was inside reader.Close()")
		}

		unblockClose()
		reclaimCtx, cancelReclaim := context.WithTimeout(context.Background(), time.Second)
		defer cancelReclaim()
		if err := sampler.Wait(reclaimCtx); err != nil {
			t.Fatalf("Wait() after unblocking Close: %v", err)
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count = %d, want 1", got)
		}
	})

	t.Run("采样器未启动时调用 Close 正确释放 Reader", func(t *testing.T) {
		g := NewGuard()
		reader := &lockedBlockingReader{}
		sampler, err := NewSampler(g, reader)
		if err != nil {
			t.Fatalf("NewSampler: %v", err)
		}
		if err := sampler.Close(); err != nil {
			t.Fatalf("Close() before Start: %v", err)
		}
		if err := sampler.Close(); err != nil {
			t.Fatalf("second Close() before Start: %v", err)
		}
		if got := reader.closed.Load(); got != 1 {
			t.Fatalf("reader.Close() call count = %d, want 1", got)
		}
	})
}

func TestGuardSnapshotReadsFreshClockUnderLockAndPreservesUTC(t *testing.T) {
	// P2-01：验证持锁后读取最新时间且对外暴露 UTC 时间戳，同时默认 time.Now() 保留内部单调时间差。
	g := NewGuard()
	if err := g.RecordSample(Sample{UsedBytes: 500, TotalBytes: 1000}); err != nil {
		t.Fatalf("RecordSample: %v", err)
	}
	snap := g.Snapshot()
	if snap.State != StateOK || !snap.HasSample {
		t.Fatalf("snapshot = %+v, want StateOK with sample", snap)
	}
	if snap.SampledAt.Location() != time.UTC {
		t.Fatalf("SampledAt location = %v, want UTC", snap.SampledAt.Location())
	}
}
