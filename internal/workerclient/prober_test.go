package workerclient

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type fakeProbeTarget struct {
	mu       sync.Mutex
	healthFn func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error)
	statusFn func(ctx context.Context) (*inferencev1.StatusResponse, error)
}

func (f *fakeProbeTarget) CheckHealth(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
	f.mu.Lock()
	fn := f.healthFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return healthpb.HealthCheckResponse_SERVING, nil
}

func (f *fakeProbeTarget) GetStatus(ctx context.Context) (*inferencev1.StatusResponse, error) {
	f.mu.Lock()
	fn := f.statusFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return &inferencev1.StatusResponse{
		WorkerId:              "worker-1",
		MaxConcurrency:        4,
		AcceptingRequests:     true,
		StatusSampledAtUnixMs: time.Now().UnixMilli(),
	}, nil
}

func probeOnce(ctx context.Context, p *Prober, instanceID string) {
	if st, ok := p.instances[instanceID]; ok {
		p.probeInstance(ctx, st)
	}
}

func isAvailable(p *Prober, instanceID string) bool {
	st, ok := p.instances[instanceID]
	if !ok {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.available
}

func healthyStatus(workerID string, now time.Time) *inferencev1.StatusResponse {
	return &inferencev1.StatusResponse{
		WorkerId:              workerID,
		MaxConcurrency:        4,
		ActiveRequests:        0,
		AcceptingRequests:     true,
		GpuGuardEnabled:       false,
		GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_DISABLED,
		StatusSampledAtUnixMs: now.UnixMilli(),
	}
}

func TestClientSingleConnReusedAcrossRPCAndHealth(t *testing.T) {
	// D2-T03：验证 New 使用指定目标地址初始化共享 conn/rpc/health 字段且 Close 幂等；
	// 实际 Generate / GenerateStream 共享 ClientConn 的复用证据由 client_test.go 的
	// TestClientReusesSingleConnWithoutPerRequestProbing 与
	// TestClientGenerateStreamReusesSingleConnWithUnary 覆盖。
	c, err := New("127.0.0.1:50051")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if c.conn == nil || c.rpc == nil || c.health == nil {
		t.Fatalf("client not properly initialized with shared conn/rpc/health: %+v", c)
	}
	if got := c.conn.Target(); got != "127.0.0.1:50051" {
		t.Fatalf("ClientConn.Target() = %q, want %q", got, "127.0.0.1:50051")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second idempotent Close() error = %v", err)
	}
}

func TestProberTwoConsecutiveSuccessesFailureResetAndRestartIdentity(t *testing.T) {
	// D2-T04 / D2-T12 / D2-T21：
	//   - 初始未就绪；第 1 次探测成功仍不可接流；连续第 2 次成功后开放；
	//   - 失败打断连续计数；再次需连续 2 次成功恢复；
	//   - Worker 进程重启（GetStatus.worker_id 变化）立即重新确认，需连续 2 次新身份探测成功才接流。
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	curNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	type event struct {
		avail  bool
		reason HealthReason
	}
	var events []event
	target := &fakeProbeTarget{
		statusFn: func(ctx context.Context) (*inferencev1.StatusResponse, error) {
			return healthyStatus("proc-v1", curNow()), nil
		},
	}
	prober := NewProber(
		map[string]ProbeTarget{"worker-a": target},
		func(id string, update HealthUpdate) {
			events = append(events, event{avail: update.Available, reason: update.Reason})
		},
		WithProberClock(curNow),
	)

	// 第 1 次成功 -> 仍不可用（consecutive=1）。
	probeOnce(context.Background(), prober, "worker-a")
	if isAvailable(prober, "worker-a") {
		t.Fatal("worker-a should not be available after only 1 success")
	}

	// 第 2 次成功 -> 可用（consecutive=2）。
	probeOnce(context.Background(), prober, "worker-a")
	if !isAvailable(prober, "worker-a") {
		t.Fatal("worker-a should be available after 2 consecutive successes")
	}

	// 探测失败 -> 立即隔离并重置计数。
	target.mu.Lock()
	target.healthFn = func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
		return healthpb.HealthCheckResponse_NOT_SERVING, nil
	}
	target.mu.Unlock()
	probeOnce(context.Background(), prober, "worker-a")
	if isAvailable(prober, "worker-a") {
		t.Fatal("worker-a should be unavailable after NOT_SERVING")
	}

	// 恢复 1 次 -> 仍不可用；再失败 -> 计数归零；再连续 2 次成功 -> 恢复可用。
	target.mu.Lock()
	target.healthFn = func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
		return healthpb.HealthCheckResponse_SERVING, nil
	}
	target.mu.Unlock()
	probeOnce(context.Background(), prober, "worker-a")
	if isAvailable(prober, "worker-a") {
		t.Fatal("worker-a must still be unavailable after 1 recovery probe")
	}
	target.mu.Lock()
	target.statusFn = func(ctx context.Context) (*inferencev1.StatusResponse, error) {
		return nil, errors.New("status rpc failed")
	}
	target.mu.Unlock()
	probeOnce(context.Background(), prober, "worker-a")

	target.mu.Lock()
	target.statusFn = func(ctx context.Context) (*inferencev1.StatusResponse, error) {
		return healthyStatus("proc-v1", curNow()), nil
	}
	target.mu.Unlock()
	probeOnce(context.Background(), prober, "worker-a")
	if isAvailable(prober, "worker-a") {
		t.Fatal("failure must have interrupted consecutive count")
	}
	probeOnce(context.Background(), prober, "worker-a")
	if !isAvailable(prober, "worker-a") {
		t.Fatal("worker-a should recover after 2 consecutive successes")
	}

	// D2-T21：Worker 重启导致 GetStatus.worker_id 变化 -> 立即重新确认，第 1 次新身份探测不直接放行，第 2 次才放行。
	target.mu.Lock()
	target.statusFn = func(ctx context.Context) (*inferencev1.StatusResponse, error) {
		return healthyStatus("proc-v2", curNow()), nil
	}
	target.mu.Unlock()
	probeOnce(context.Background(), prober, "worker-a")
	if isAvailable(prober, "worker-a") {
		t.Fatal("worker-a must require re-confirmation when runtime worker_id changes")
	}
	probeOnce(context.Background(), prober, "worker-a")
	if !isAvailable(prober, "worker-a") {
		t.Fatal("worker-a should become available on 2nd consecutive probe of new worker_id")
	}
	if len(events) == 0 {
		t.Fatal("expected availability callbacks")
	}
}

func TestProberStaleProbeDoesNotOverrideFreshInferenceFailure(t *testing.T) {
	// D2-T13 并发竞态：探测开始 -> 推理遇故障并 ReportFailure 隔离 -> 旧探测成功返回 -> 不得覆盖新故障。
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	var blockOnce sync.Once

	target := &fakeProbeTarget{
		statusFn: func(ctx context.Context) (*inferencev1.StatusResponse, error) {
			blockOnce.Do(func() {
				close(probeEntered)
				<-releaseProbe
			})
			return healthyStatus("proc-1", now), nil
		},
	}

	var lastAvail atomic.Bool
	prober := NewProber(
		map[string]ProbeTarget{"worker-a": target},
		func(id string, update HealthUpdate) {
			lastAvail.Store(update.Available)
		},
		WithProberClock(func() time.Time { return now }),
	)

	// 先发起在途探测并卡在 statusFn 中。
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		probeOnce(context.Background(), prober, "worker-a")
	}()
	select {
	case <-probeEntered:
	case <-time.After(time.Second):
		t.Fatal("probe did not enter statusFn")
	}

	// 探测在途期间推理 RPC 发生故障，触发 ReportFailure 递增 version 并隔离。
	prober.ReportFailure("worker-a", ReasonUnavailable)
	if isAvailable(prober, "worker-a") || lastAvail.Load() {
		t.Fatal("worker-a must be unavailable immediately after ReportFailure")
	}

	// 放行旧探测，其成功结果必须被丢弃（连 consecutiveSuccess 都不得累加）。
	close(releaseProbe)
	select {
	case <-probeDone:
	case <-time.After(time.Second):
		t.Fatal("probe did not finish")
	}
	if isAvailable(prober, "worker-a") || lastAvail.Load() {
		t.Fatal("stale probe result overrode fresh inference failure")
	}

	// 紧接着 1 次新探测成功仍不足 2 次（证明旧探测未累加计数），第 2 次新探测才恢复。
	probeOnce(context.Background(), prober, "worker-a")
	if isAvailable(prober, "worker-a") {
		t.Fatal("stale probe must not contribute to consecutive success count")
	}
	probeOnce(context.Background(), prober, "worker-a")
	if !isAvailable(prober, "worker-a") {
		t.Fatal("worker-a should recover after 2 fresh consecutive successes")
	}
}

func TestProberGPUGuardStalenessAndIndependentTimestamps(t *testing.T) {
	// D2-T15：覆盖 GPU_GUARD_STATE_PAUSED、GPU_GUARD_STATE_STALE、缺样本、
	// status 时间与 GPU 样本时间独立过期及未来时间戳拒绝。
	base := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	used := uint64(4096)
	total := uint64(10000)
	freshGPU := base.UnixMilli()
	staleGPU := base.Add(-6 * time.Second).UnixMilli()
	futureTS := base.Add(30 * time.Second).UnixMilli()

	cases := []struct {
		name       string
		resp       *inferencev1.StatusResponse
		wantAvail  bool
		wantReason HealthReason
	}{
		{
			name: "GPU 启用且 OK 且双时间戳新鲜",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     true,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_OK,
				GpuMemoryUsedBytes:    &used,
				GpuMemoryTotalBytes:   &total,
				GpuSampledAtUnixMs:    &freshGPU,
				StatusSampledAtUnixMs: base.UnixMilli(),
			},
			wantAvail:  true,
			wantReason: ReasonNone,
		},
		{
			name: "GPU 高水位暂停 PAUSED",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     false,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_PAUSED,
				GpuMemoryUsedBytes:    &used,
				GpuMemoryTotalBytes:   &total,
				GpuSampledAtUnixMs:    &freshGPU,
				StatusSampledAtUnixMs: base.UnixMilli(),
			},
			wantAvail:  false,
			wantReason: ReasonGPUGuard,
		},
		{
			name: "GPU 状态 STALE",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     false,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_STALE,
				StatusSampledAtUnixMs: base.UnixMilli(),
			},
			wantAvail:  false,
			wantReason: ReasonGPUStale,
		},
		{
			name: "GPU 启用但缺少有效 GPU 样本",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     true,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_OK,
				StatusSampledAtUnixMs: base.UnixMilli(),
			},
			wantAvail:  false,
			wantReason: ReasonGPUStale,
		},
		{
			name: "status 时间新鲜但 GPU 样本超过 5 秒独立过期",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     true,
				GpuGuardEnabled:       true,
				GpuGuardState:         inferencev1.GpuGuardState_GPU_GUARD_STATE_OK,
				GpuMemoryUsedBytes:    &used,
				GpuMemoryTotalBytes:   &total,
				GpuSampledAtUnixMs:    &staleGPU,
				StatusSampledAtUnixMs: base.UnixMilli(),
			},
			wantAvail:  false,
			wantReason: ReasonGPUStale,
		},
		{
			name: "status 样本超过 5 秒过期",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     true,
				StatusSampledAtUnixMs: base.Add(-6 * time.Second).UnixMilli(),
			},
			wantAvail:  false,
			wantReason: ReasonUnavailable,
		},
		{
			name: "未来时间戳被拒绝",
			resp: &inferencev1.StatusResponse{
				WorkerId:              "w1",
				MaxConcurrency:        4,
				AcceptingRequests:     true,
				StatusSampledAtUnixMs: futureTS,
			},
			wantAvail:  false,
			wantReason: ReasonUnavailable,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotReason HealthReason
			target := &fakeProbeTarget{
				statusFn: func(ctx context.Context) (*inferencev1.StatusResponse, error) {
					return tc.resp, nil
				},
			}
			prober := NewProber(
				map[string]ProbeTarget{"w1": target},
				func(id string, update HealthUpdate) {
					gotReason = update.Reason
				},
				WithProberClock(func() time.Time { return base }),
			)
			probeOnce(context.Background(), prober, "w1")
			probeOnce(context.Background(), prober, "w1")
			if isAvailable(prober, "w1") != tc.wantAvail {
				t.Fatalf("available = %v, want %v (reason=%q)", isAvailable(prober, "w1"), tc.wantAvail, gotReason)
			}
			if gotReason != tc.wantReason {
				t.Fatalf("reason = %q, want %q", gotReason, tc.wantReason)
			}
		})
	}
}

func TestProberSlowNodeDoesNotBlockHealthyNodeAndStopIsBounded(t *testing.T) {
	// D2-T20：慢节点不得串行拖住健康节点；Gateway 停机 Stop() 必须有界退出且停止后不得重新开放实例。
	slowTarget := &fakeProbeTarget{
		healthFn: func(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
			<-ctx.Done()
			return healthpb.HealthCheckResponse_UNKNOWN, ctx.Err()
		},
	}
	fastTarget := &fakeProbeTarget{
		statusFn: func(ctx context.Context) (*inferencev1.StatusResponse, error) {
			return healthyStatus("fast-proc", time.Now()), nil
		},
	}

	fastReady := make(chan struct{})
	var fastOnce sync.Once
	var reopenedAfterStop atomic.Bool
	var stopped atomic.Bool

	prober := NewProber(
		map[string]ProbeTarget{
			"slow": slowTarget,
			"fast": fastTarget,
		},
		func(id string, update HealthUpdate) {
			if stopped.Load() && update.Available {
				reopenedAfterStop.Store(true)
			}
			if id == "fast" && update.Available {
				fastOnce.Do(func() { close(fastReady) })
			}
		},
		WithProbeInterval(10*time.Millisecond),
		WithProbeTimeout(50*time.Millisecond),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prober.Start(ctx)

	select {
	case <-fastReady:
	case <-time.After(time.Second):
		t.Fatal("fast node was blocked by slow node probing")
	}

	stopped.Store(true)
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		prober.Stop()
	}()
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("prober.Stop() did not exit within bounded time")
	}
	if reopenedAfterStop.Load() {
		t.Fatal("prober reopened an instance after Stop()")
	}
}

func TestProberP1_01PublishRaceAfterEpochCheckDoesNotReopenFailedInstance(t *testing.T) {
	// D2-01 运行期复现：探测 2 在锁内通过 version 校验并解锁后、实际发布到下游之前被阻塞；
	// 期间推理失败调用 ReportFailure 先行发布 available=false，随后放行旧探测 2 的发布，
	// 下游最终状态绝不得被旧探测重新开放为 available=true。
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	target := &fakeProbeTarget{
		statusFn: func(ctx context.Context) (*inferencev1.StatusResponse, error) {
			return healthyStatus("proc-1", now), nil
		},
	}

	probe2NotifyEntered := make(chan struct{})
	releaseProbe2Notify := make(chan struct{})
	var blockOnce sync.Once

	var (
		sinkMu      sync.Mutex
		sinkAvail   bool
		sinkVersion uint64
		probe2Ver   uint64
		failVer     uint64
	)
	prober := NewProber(
		map[string]ProbeTarget{"worker-a": target},
		func(id string, update HealthUpdate) {
			if update.Available {
				blockOnce.Do(func() {
					sinkMu.Lock()
					probe2Ver = update.Version
					sinkMu.Unlock()
					close(probe2NotifyEntered)
					<-releaseProbe2Notify
				})
			} else if update.Reason == ReasonUnavailable && probe2Ver > 0 {
				sinkMu.Lock()
				failVer = update.Version
				sinkMu.Unlock()
			}
			sinkMu.Lock()
			if update.Version > sinkVersion {
				sinkVersion = update.Version
				sinkAvail = update.Available
			}
			sinkMu.Unlock()
		},
		WithProberClock(func() time.Time { return now }),
	)

	// 第 1 次探测：consecutive=1，仍为 false。
	probeOnce(context.Background(), prober, "worker-a")

	// 第 2 次探测在协程中执行，会在 st.mu 解锁后、写入下游前卡在 probe2NotifyEntered。
	probe2Done := make(chan struct{})
	go func() {
		defer close(probe2Done)
		probeOnce(context.Background(), prober, "worker-a")
	}()
	select {
	case <-probe2NotifyEntered:
	case <-time.After(time.Second):
		t.Fatal("probe 2 did not reach notify barrier")
	}

	// 推理故障在探测 2 实际发布前调用 ReportFailure，获得更高单调版本号。
	prober.ReportFailure("worker-a", ReasonUnavailable)

	// 放行迟到的探测 2 发布。
	close(releaseProbe2Notify)
	select {
	case <-probe2Done:
	case <-time.After(time.Second):
		t.Fatal("probe 2 did not finish")
	}

	sinkMu.Lock()
	gotAvail := sinkAvail
	gotProbe2Ver := probe2Ver
	gotFailVer := failVer
	sinkMu.Unlock()
	if gotFailVer <= gotProbe2Ver {
		t.Fatalf("expected ReportFailure version (%d) > delayed probe 2 version (%d)", gotFailVer, gotProbe2Ver)
	}
	if gotAvail {
		t.Fatal("delayed probe 2 notify reopened failed instance in downstream sink after ReportFailure")
	}
}
