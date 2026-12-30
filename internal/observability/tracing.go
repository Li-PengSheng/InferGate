package observability

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/stats"
)

const (
	instrumentationScopeName = "github.com/Li-PengSheng/InferGate"
	// DefaultTracingShutdownTimeout 限制停机阶段 Trace 刷出与关闭的最大等待时长，避免后端不可用拖垮有界停机。
	DefaultTracingShutdownTimeout = 3 * time.Second
)

// TracingConfig 描述进程级 OpenTelemetry Trace 导出配置。
type TracingConfig struct {
	Enabled      bool
	OTLPEndpoint string
	ServiceName  string
	SampleRatio  float64
}

// InitTracing 初始化进程级 OpenTelemetry 追踪器与 W3C TraceContext 传播器。
//
// 安全与停机边界：
//   - 仅注册 W3C TraceContext（不传播 Baggage），避免敏感上下文被意外透传至第三方上游；
//   - Enabled=false 时零网络建连、零后台协程，不依赖 Jaeger；
//   - Enabled=true 时使用官方有界 BatchSpanProcessor 异步导出，Jaeger 故障绝不阻塞推理主链路；
//   - 调用方必须在 HTTP/gRPC 业务排空完成后，以独立有界超时 Context 调用返回的 shutdown 函数。
func InitTracing(ctx context.Context, cfg TracingConfig) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if !cfg.Enabled {
		return func(context.Context) error { return nil }, nil
	}

	exporter, err := otlptracegrpc.New(
		ctx,
		otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint),
		otlptracegrpc.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(normalizeLabel(cfg.ServiceName, "infergate")),
	)

	ratio := cfg.SampleRatio
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// Tracer 返回项目统一的 OpenTelemetry Tracer（未启用导出时为轻量 Noop Tracer）。
func Tracer() trace.Tracer {
	return otel.Tracer(instrumentationScopeName)
}

// GRPCClientStatsHandler 返回带健康/状态过滤器的官方 otelgrpc 客户端 StatsHandler。
func GRPCClientStatsHandler() stats.Handler {
	return otelgrpc.NewClientHandler(otelgrpc.WithFilter(traceRPCFilter))
}

// GRPCServerStatsHandler 返回带健康/状态过滤器的官方 otelgrpc 服务端 StatsHandler。
func GRPCServerStatsHandler() stats.Handler {
	return otelgrpc.NewServerHandler(otelgrpc.WithFilter(traceRPCFilter))
}

// traceRPCFilter 过滤高频内部健康探活与状态轮询，防止 Health.Check 与 GetStatus 产生海量噪音 Trace。
func traceRPCFilter(info *stats.RPCTagInfo) bool {
	if info == nil {
		return false
	}
	if strings.HasPrefix(info.FullMethodName, "/grpc.health.v1.Health/") {
		return false
	}
	if info.FullMethodName == "/inference.v1.InferenceService/GetStatus" {
		return false
	}
	return true
}
