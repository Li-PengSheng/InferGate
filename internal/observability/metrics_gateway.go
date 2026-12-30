// Package observability 提供 InferGate 的独立 Prometheus 指标注册表与 OpenTelemetry 跨进程追踪装配。
//
// 边界说明：
//   - 每个进程持有独立 *prometheus.Registry，严禁依赖全局默认 Registry 导致测试或重载重复注册；
//   - Gauge 指标通过自定义 Collector 直接读取 Scheduler、Admission、Guard 的权威快照，不复制业务状态，
//     不在业务锁内执行网络 I/O 或硬件采样；
//   - 所有指标标签均为有限枚举集合，严禁出现 request_id、trace_id、密钥、提示词或任意用户模型字符串。
package observability

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Histogram 耗时桶定义（单位：秒）：
//   - queueWaitBuckets 覆盖 5ms–5s，贴合默认 2s 排队上限与排队超时边界；
//   - latencyBuckets 覆盖 10ms–30s，兼顾 Mock（毫秒级）、CPU Ollama（数秒至十余秒）与远程 HTTP 推理。
//
// 以上桶边界为实验与可观测初值，不宣称为任意生产负载的最优配置。
var (
	queueWaitBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5}
	latencyBuckets   = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
)

// StreamOutcome 固定为 SPEC 第 5 节规定的四类流式终态，与 HTTP 状态码严格独立。
const (
	StreamOutcomeCompleted = "completed"
	StreamOutcomeCancelled = "cancelled"
	StreamOutcomeExpired   = "expired"
	StreamOutcomeFailed    = "failed"
)

// TTFTKind 区分首个有效文本增量与纯工具流的首个有效工具增量。
const (
	TTFTKindText = "text"
	TTFTKindTool = "tool"
)

// PoolStateReader 为 GatewayMetrics 提供单次抓取时的池状态快照读取能力，
// 避免在指标层重复维护 queued/running 副本。
type PoolStateReader interface {
	PoolNames() []string
	PoolMetricsSnapshot(poolName string) (running int, queued int, ok bool)
}

// GatewayMetrics 持有 Gateway 进程独立的 Prometheus Registry 与全部核心业务指标。
type GatewayMetrics struct {
	registry *prometheus.Registry

	requestsTotal         *prometheus.CounterVec
	rejectedTotal         *prometheus.CounterVec
	queueWaitSeconds      *prometheus.HistogramVec
	ttftSeconds           *prometheus.HistogramVec
	streamOutcomesTotal   *prometheus.CounterVec
	grpcStreamOpenSeconds *prometheus.HistogramVec
	grpcStreamRecvSeconds *prometheus.HistogramVec
}

// NewGatewayMetrics 创建并注册 Gateway 全部 Prometheus 指标；
// poolReader 可选，非 nil 时注册直读 Scheduler 快照的 queue_depth 与 inflight Collector。
func NewGatewayMetrics(poolReader PoolStateReader) (*GatewayMetrics, error) {
	reg := prometheus.NewRegistry()

	m := &GatewayMetrics{
		registry: reg,
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "requests_total",
			Help: "Total inference requests handled by Gateway (excludes /healthz and /metrics).",
		}, []string{"pool", "operation", "status_class"}),
		rejectedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rejected_total",
			Help: "Total rejected inference requests by pool and finite reason.",
		}, []string{"pool", "reason"}),
		queueWaitSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "queue_wait_seconds",
			Help:    "Time spent waiting in the Gateway FIFO queue for actually queued requests.",
			Buckets: queueWaitBuckets,
		}, []string{"pool", "outcome"}),
		ttftSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ttft_seconds",
			Help:    "Time from HTTP entry to first flushed non-empty text delta or first tool delta.",
			Buckets: latencyBuckets,
		}, []string{"pool", "kind"}),
		streamOutcomesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "stream_outcomes_total",
			Help: "Final streaming outcomes independent of HTTP status code.",
		}, []string{"pool", "outcome"}),
		grpcStreamOpenSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "grpc_stream_open_seconds",
			Help:    "Duration to open a local Worker GenerateStream RPC.",
			Buckets: queueWaitBuckets,
		}, []string{"pool", "outcome"}),
		grpcStreamRecvSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "grpc_stream_recv_seconds",
			Help:    "Total duration of a local Worker GenerateStream Recv lifecycle.",
			Buckets: latencyBuckets,
		}, []string{"pool", "outcome"}),
	}

	collectors := []prometheus.Collector{
		m.requestsTotal,
		m.rejectedTotal,
		m.queueWaitSeconds,
		m.ttftSeconds,
		m.streamOutcomesTotal,
		m.grpcStreamOpenSeconds,
		m.grpcStreamRecvSeconds,
	}
	if poolReader != nil {
		collectors = append(collectors, newPoolStateCollector(poolReader))
	}
	for _, c := range collectors {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// Registry 返回当前 GatewayMetrics 专属的只读/可 Gather Registry。
func (m *GatewayMetrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}
	return m.registry
}

// Handler 返回暴露 GET /metrics 的标准 Prometheus HTTP Handler。
func (m *GatewayMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// ObserveRequest 记录一次 Gateway 推理入口请求的最终状态（每次请求仅调用一次）。
func (m *GatewayMetrics) ObserveRequest(pool, operation, statusClass string) {
	if m == nil {
		return
	}
	m.requestsTotal.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(operation, "unknown"), normalizeLabel(statusClass, "unknown")).Inc()
}

// ObserveRejection 按有限原因记录一次推理请求拒绝（每次拒绝仅调用一次）。
func (m *GatewayMetrics) ObserveRejection(pool, reason string) {
	if m == nil {
		return
	}
	m.rejectedTotal.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(reason, "unknown")).Inc()
}

// ObserveQueueWait 记录一次真实入队请求的排队耗时（直接派发未入队绝不调用本方法）。
func (m *GatewayMetrics) ObserveQueueWait(pool, outcome string, d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.queueWaitSeconds.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(outcome, "unknown")).Observe(d.Seconds())
}

// ObserveTTFT 记录从 HTTP 入口到首个成功刷出的非空文本增量或首个工具增量的耗时。
func (m *GatewayMetrics) ObserveTTFT(pool, kind string, d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.ttftSeconds.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(kind, TTFTKindText)).Observe(d.Seconds())
}

// ObserveStreamOutcome 记录一次流式请求的唯一终态（completed / cancelled / expired / failed）。
func (m *GatewayMetrics) ObserveStreamOutcome(pool, outcome string) {
	if m == nil {
		return
	}
	m.streamOutcomesTotal.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(outcome, StreamOutcomeFailed)).Inc()
}

// ObserveGRPCStreamOpen 记录本地 gRPC GenerateStream 建流耗时。
func (m *GatewayMetrics) ObserveGRPCStreamOpen(pool, outcome string, d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.grpcStreamOpenSeconds.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(outcome, "error")).Observe(d.Seconds())
}

// ObserveGRPCStreamRecv 记录本地 gRPC GenerateStream 完整 Recv 生命周期耗时。
func (m *GatewayMetrics) ObserveGRPCStreamRecv(pool, outcome string, d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.grpcStreamRecvSeconds.WithLabelValues(normalizeLabel(pool, "unknown"), normalizeLabel(outcome, StreamOutcomeFailed)).Observe(d.Seconds())
}

type poolStateCollector struct {
	reader     PoolStateReader
	queueDesc  *prometheus.Desc
	inflightDc *prometheus.Desc
}

func newPoolStateCollector(reader PoolStateReader) prometheus.Collector {
	return &poolStateCollector{
		reader: reader,
		queueDesc: prometheus.NewDesc(
			"queue_depth",
			"Current number of requests waiting in the Gateway FIFO queue per pool.",
			[]string{"pool"},
			nil,
		),
		inflightDc: prometheus.NewDesc(
			"inflight",
			"Current number of in-flight requests holding a Scheduler Lease per pool.",
			[]string{"pool"},
			nil,
		),
	}
}

func (c *poolStateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.queueDesc
	ch <- c.inflightDc
}

func (c *poolStateCollector) Collect(ch chan<- prometheus.Metric) {
	for _, pool := range c.reader.PoolNames() {
		running, queued, ok := c.reader.PoolMetricsSnapshot(pool)
		if !ok {
			continue
		}
		ch <- prometheus.MustNewConstMetric(c.queueDesc, prometheus.GaugeValue, float64(queued), pool)
		ch <- prometheus.MustNewConstMetric(c.inflightDc, prometheus.GaugeValue, float64(running), pool)
	}
}

func normalizeLabel(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}
