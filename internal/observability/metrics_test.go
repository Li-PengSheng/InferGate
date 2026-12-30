package observability

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

type fakePoolReader struct {
	pools map[string][2]int
	order []string
}

func (f *fakePoolReader) PoolNames() []string { return f.order }
func (f *fakePoolReader) PoolMetricsSnapshot(name string) (int, int, bool) {
	v, ok := f.pools[name]
	return v[0], v[1], ok
}

func gatherMap(t *testing.T, mfs []*dto.MetricFamily) map[string]*dto.MetricFamily {
	t.Helper()
	out := make(map[string]*dto.MetricFamily, len(mfs))
	for _, mf := range mfs {
		out[mf.GetName()] = mf
	}
	return out
}

func TestGatewayMetricsIndependentRegistriesAndSnapshots(t *testing.T) {
	// D3-T01 / D3-T02 / D3-T03 / D3-T04：
	//   - 两个独立 GatewayMetrics 互不冲突、无重复注册；
	//   - queue_depth / inflight 直读 PoolStateReader 快照；
	//   - requests_total / rejected_total / queue_wait_seconds / ttft_seconds / stream_outcomes_total 准确采集。
	reader := &fakePoolReader{
		order: []string{"mock-chat", "remote-chat"},
		pools: map[string][2]int{
			"mock-chat":   {2, 3},
			"remote-chat": {1, 0},
		},
	}
	m1, err := NewGatewayMetrics(reader)
	if err != nil {
		t.Fatalf("NewGatewayMetrics(1) error = %v", err)
	}
	m2, err := NewGatewayMetrics(reader)
	if err != nil {
		t.Fatalf("NewGatewayMetrics(2) error = %v", err)
	}
	if m1.Registry() == m2.Registry() {
		t.Fatal("expected distinct registries per GatewayMetrics instance")
	}

	m1.ObserveRequest("mock-chat", "unary", "2xx")
	m1.ObserveRejection("mock-chat", "queue_full")
	m1.ObserveQueueWait("mock-chat", "dispatched", 150*time.Millisecond)
	m1.ObserveTTFT("mock-chat", TTFTKindText, 80*time.Millisecond)
	m1.ObserveStreamOutcome("mock-chat", StreamOutcomeCompleted)

	mfs, err := m1.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	byName := gatherMap(t, mfs)
	for _, required := range []string{
		"requests_total",
		"rejected_total",
		"queue_depth",
		"inflight",
		"queue_wait_seconds",
		"ttft_seconds",
		"stream_outcomes_total",
	} {
		if _, ok := byName[required]; !ok {
			t.Fatalf("missing expected metric family %q", required)
		}
	}

	// 验证 queue_depth / inflight 与底层快照一致。
	var gotMockQueue, gotMockInflight float64
	for _, m := range byName["queue_depth"].GetMetric() {
		if m.GetLabel()[0].GetValue() == "mock-chat" {
			gotMockQueue = m.GetGauge().GetValue()
		}
	}
	for _, m := range byName["inflight"].GetMetric() {
		if m.GetLabel()[0].GetValue() == "mock-chat" {
			gotMockInflight = m.GetGauge().GetValue()
		}
	}
	if gotMockQueue != 3 || gotMockInflight != 2 {
		t.Fatalf("mock-chat (queue, inflight) = (%v, %v), want (3, 2)", gotMockQueue, gotMockInflight)
	}
}

func TestWorkerMetricsMockGaugeAndGPUStates(t *testing.T) {
	// D3-T05 / D3-T12 / D3-T13：
	//   - Mock Worker 空闲时 mock_worker_active_requests == 0，执行中变化；
	//   - 非 Mock Worker（Ollama）不暴露 mock_worker_active_requests；
	//   - GPU 未启用或无样本时不输出 gpu_memory_ratio / gpu_sample_age_seconds（不伪造 0%），
	//     有样本时精确输出占比、样本年龄与对应 gpu_guard_state。
	snap := WorkerSnapshot{
		ActiveRequests:  0,
		GPUGuardEnabled: false,
		GPUGuardState:   "disabled",
	}
	mockMetrics, err := NewWorkerMetrics(true, func() WorkerSnapshot { return snap })
	if err != nil {
		t.Fatalf("NewWorkerMetrics(mock) error = %v", err)
	}

	mfs, err := mockMetrics.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather(mock idle) error = %v", err)
	}
	byName := gatherMap(t, mfs)
	if got := byName["mock_worker_active_requests"].GetMetric()[0].GetGauge().GetValue(); got != 0 {
		t.Fatalf("idle mock_worker_active_requests = %v, want 0", got)
	}
	if _, exists := byName["gpu_memory_ratio"]; exists {
		t.Fatal("gpu_memory_ratio must not be exported when GPU guard is disabled")
	}

	// 模拟执行中 active=2。
	snap.ActiveRequests = 2
	mockMetrics.ObserveRejection("unary", "capacity_full")
	mockMetrics.ObserveExecution("unary", "ok", 250*time.Millisecond)
	mfs, _ = mockMetrics.Registry().Gather()
	byName = gatherMap(t, mfs)
	if got := byName["mock_worker_active_requests"].GetMetric()[0].GetGauge().GetValue(); got != 2 {
		t.Fatalf("active mock_worker_active_requests = %v, want 2", got)
	}
	if _, ok := byName["worker_rejected_total"]; !ok {
		t.Fatal("missing worker_rejected_total")
	}
	if _, ok := byName["worker_execution_seconds"]; !ok {
		t.Fatal("missing worker_execution_seconds")
	}

	// 非 Mock Ollama + GPU 启用但无首样本（STALE）：无 mock_worker_active_requests，无 gpu_memory_ratio。
	ollamaSnap := WorkerSnapshot{
		ActiveRequests:  1,
		GPUGuardEnabled: true,
		GPUGuardState:   "stale",
		HasGPUSample:    false,
	}
	ollamaMetrics, err := NewWorkerMetrics(false, func() WorkerSnapshot { return ollamaSnap })
	if err != nil {
		t.Fatalf("NewWorkerMetrics(ollama) error = %v", err)
	}
	mfs, _ = ollamaMetrics.Registry().Gather()
	byName = gatherMap(t, mfs)
	if _, exists := byName["mock_worker_active_requests"]; exists {
		t.Fatal("non-mock worker must not expose mock_worker_active_requests")
	}
	if _, exists := byName["gpu_memory_ratio"]; exists {
		t.Fatal("gpu_memory_ratio must not be exported when HasGPUSample is false")
	}

	// 取得有效高水位样本（PAUSED）：精确输出 ratio=0.91、age=1.5s、gpu_guard_state{state="paused"}=1。
	ollamaSnap.GPUGuardState = "paused"
	ollamaSnap.HasGPUSample = true
	ollamaSnap.GPUMemoryRatio = 0.91
	ollamaSnap.GPUSampleAge = 1500 * time.Millisecond
	mfs, _ = ollamaMetrics.Registry().Gather()
	byName = gatherMap(t, mfs)
	if got := byName["gpu_memory_ratio"].GetMetric()[0].GetGauge().GetValue(); got != 0.91 {
		t.Fatalf("gpu_memory_ratio = %v, want 0.91", got)
	}
	if got := byName["gpu_sample_age_seconds"].GetMetric()[0].GetGauge().GetValue(); got != 1.5 {
		t.Fatalf("gpu_sample_age_seconds = %v, want 1.5", got)
	}
	var pausedVal float64
	for _, m := range byName["gpu_guard_state"].GetMetric() {
		if m.GetLabel()[0].GetValue() == "paused" {
			pausedVal = m.GetGauge().GetValue()
		}
	}
	if pausedVal != 1 {
		t.Fatalf("gpu_guard_state{state=paused} = %v, want 1", pausedVal)
	}
}
