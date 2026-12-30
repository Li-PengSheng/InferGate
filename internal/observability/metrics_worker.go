package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// WorkerSnapshot 描述单次 Prometheus 抓取时从 Worker 权威内存状态读取的一致快照。
// 禁止在抓取回调中同步调用 NVML、nvidia-smi 或网络 I/O。
type WorkerSnapshot struct {
	ActiveRequests  int
	GPUGuardEnabled bool
	// GPUGuardState 仅取有限枚举："disabled"、"ok"、"paused"、"stale"。
	GPUGuardState string
	// HasGPUSample 为 true 时才输出 gpu_memory_ratio 与 gpu_sample_age_seconds，
	// 未启用 GPU 保护或尚无有效样本时绝不伪造 0%。
	HasGPUSample   bool
	GPUMemoryRatio float64
	GPUSampleAge   time.Duration
}

// WorkerStateReader 由 Worker Admission/Guard 提供单次一致快照读取能力。
type WorkerStateReader func() WorkerSnapshot

// WorkerMetrics 持有 Worker 进程独立的 Prometheus Registry 与全部执行/资源指标。
type WorkerMetrics struct {
	registry *prometheus.Registry

	rejectedTotal    *prometheus.CounterVec
	executionSeconds *prometheus.HistogramVec
}

// NewWorkerMetrics 创建并注册 Worker 独立指标：
//   - isMock=true 时额外暴露 SPEC/F2 HPA 精确名称 mock_worker_active_requests（空闲输出 0）；
//   - 始终暴露 worker_active_requests、worker_rejected_total、worker_execution_seconds 与 GPU 保护状态指标。
func NewWorkerMetrics(isMock bool, stateReader WorkerStateReader) (*WorkerMetrics, error) {
	reg := prometheus.NewRegistry()

	m := &WorkerMetrics{
		registry: reg,
		rejectedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "worker_rejected_total",
			Help: "Total requests rejected by Worker admission, GPU guard, or validation.",
		}, []string{"operation", "reason"}),
		executionSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "worker_execution_seconds",
			Help:    "Duration of actual Worker executor execution.",
			Buckets: latencyBuckets,
		}, []string{"operation", "outcome"}),
	}

	collectors := []prometheus.Collector{
		m.rejectedTotal,
		m.executionSeconds,
	}
	if stateReader != nil {
		collectors = append(collectors, newWorkerStateCollector(isMock, stateReader))
	}
	for _, c := range collectors {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// Registry 返回当前 WorkerMetrics 专属 Registry。
func (m *WorkerMetrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// Handler 返回暴露 GET /metrics 的标准 Prometheus HTTP Handler。
func (m *WorkerMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveRejection 记录 Worker 侧一次准入、显存保护或校验拒绝。
func (m *WorkerMetrics) ObserveRejection(operation, reason string) {
	if m == nil {
		return
	}
	m.rejectedTotal.WithLabelValues(normalizeLabel(operation, "unknown"), normalizeLabel(reason, "unknown")).Inc()
}

// ObserveExecution 记录 Worker 侧一次真实执行器调用耗时。
func (m *WorkerMetrics) ObserveExecution(operation, outcome string, d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.executionSeconds.WithLabelValues(normalizeLabel(operation, "unknown"), normalizeLabel(outcome, "error")).Observe(d.Seconds())
}

type workerStateCollector struct {
	isMock         bool
	reader         WorkerStateReader
	mockActiveDesc *prometheus.Desc
	activeDesc     *prometheus.Desc
	gpuRatioDesc   *prometheus.Desc
	gpuAgeDesc     *prometheus.Desc
	gpuStateDesc   *prometheus.Desc
	knownGPUStates []string
}

func newWorkerStateCollector(isMock bool, reader WorkerStateReader) prometheus.Collector {
	return &workerStateCollector{
		isMock: isMock,
		reader: reader,
		mockActiveDesc: prometheus.NewDesc(
			"mock_worker_active_requests",
			"Current active inference requests on this Mock Worker (instant Gauge, 0 when idle, used by F2 HPA).",
			nil,
			nil,
		),
		activeDesc: prometheus.NewDesc(
			"worker_active_requests",
			"Current active inference requests admitted on this Worker.",
			nil,
			nil,
		),
		gpuRatioDesc: prometheus.NewDesc(
			"gpu_memory_ratio",
			"Current GPU memory usage ratio (used/total) from the latest valid sample.",
			nil,
			nil,
		),
		gpuAgeDesc: prometheus.NewDesc(
			"gpu_sample_age_seconds",
			"Age in seconds of the latest valid GPU memory sample.",
			nil,
			nil,
		),
		gpuStateDesc: prometheus.NewDesc(
			"gpu_guard_state",
			"Current Worker GPU guard state (1 for active state, 0 otherwise).",
			[]string{"state"},
			nil,
		),
		knownGPUStates: []string{"disabled", "ok", "paused", "stale"},
	}
}

func (c *workerStateCollector) Describe(ch chan<- *prometheus.Desc) {
	if c.isMock {
		ch <- c.mockActiveDesc
	}
	ch <- c.activeDesc
	ch <- c.gpuRatioDesc
	ch <- c.gpuAgeDesc
	ch <- c.gpuStateDesc
}

func (c *workerStateCollector) Collect(ch chan<- prometheus.Metric) {
	snap := c.reader()
	if c.isMock {
		ch <- prometheus.MustNewConstMetric(c.mockActiveDesc, prometheus.GaugeValue, float64(snap.ActiveRequests))
	}
	ch <- prometheus.MustNewConstMetric(c.activeDesc, prometheus.GaugeValue, float64(snap.ActiveRequests))

	activeState := snap.GPUGuardState
	if !snap.GPUGuardEnabled || activeState == "" {
		activeState = "disabled"
	}
	for _, st := range c.knownGPUStates {
		val := 0.0
		if st == activeState {
			val = 1.0
		}
		ch <- prometheus.MustNewConstMetric(c.gpuStateDesc, prometheus.GaugeValue, val, st)
	}

	// 仅在启用 GPU 保护且已取得至少一个有效样本时才输出显存占比与样本年龄，绝不伪造 0%。
	if snap.GPUGuardEnabled && snap.HasGPUSample {
		age := snap.GPUSampleAge.Seconds()
		if age < 0 {
			age = 0
		}
		ch <- prometheus.MustNewConstMetric(c.gpuRatioDesc, prometheus.GaugeValue, snap.GPUMemoryRatio)
		ch <- prometheus.MustNewConstMetric(c.gpuAgeDesc, prometheus.GaugeValue, age)
	}
}
