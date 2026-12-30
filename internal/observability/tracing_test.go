package observability

import (
	"context"
	"net"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type traceTestInferenceServer struct {
	inferencev1.UnimplementedInferenceServiceServer
}

func (s *traceTestInferenceServer) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	_, span := Tracer().Start(ctx, "worker.executor.generate")
	defer span.End()
	out := "traced"
	return &inferencev1.GenerateResponse{
		Model:        req.GetModel(),
		Message:      &inferencev1.Message{Role: "assistant", Content: &out},
		FinishReason: "stop",
	}, nil
}

func (s *traceTestInferenceServer) GetStatus(context.Context, *inferencev1.StatusRequest) (*inferencev1.StatusResponse, error) {
	return &inferencev1.StatusResponse{WorkerId: "w1", MaxConcurrency: 1, AcceptingRequests: true}, nil
}

func TestTracingCrossProcessGRPCPropagationAndHealthFilter(t *testing.T) {
	// D3-T14：验证跨真实 loopback gRPC 边界的 W3C TraceContext 传播（同 TraceID、正确 Parent/Child），
	// 且 Health.Check 与 GetStatus 被过滤器排除不产生噪音 Span。
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	grpcSrv := grpc.NewServer(grpc.StatsHandler(GRPCServerStatsHandler()))
	inferencev1.RegisterInferenceServiceServer(grpcSrv, &traceTestInferenceServer{})
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("inference.v1.InferenceService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)
	go func() { _ = grpcSrv.Serve(ln) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient(
		ln.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(GRPCClientStatsHandler()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	infClient := inferencev1.NewInferenceServiceClient(conn)
	healthClient := healthpb.NewHealthClient(conn)

	// 1. Health.Check 与 GetStatus 不应产生任何 Span。
	if _, err := healthClient.Check(context.Background(), &healthpb.HealthCheckRequest{Service: "inference.v1.InferenceService"}); err != nil {
		t.Fatalf("Health.Check error = %v", err)
	}
	if _, err := infClient.GetStatus(context.Background(), &inferencev1.StatusRequest{}); err != nil {
		t.Fatalf("GetStatus error = %v", err)
	}
	if got := len(recorder.Ended()); got != 0 {
		t.Fatalf("health/status probes emitted %d spans, want 0", got)
	}

	// 2. Generate 请求携带 Gateway 父 Span 跨越 gRPC 边界到达 Worker Executor Span。
	rootCtx, rootSpan := Tracer().Start(context.Background(), "gateway.chat_completions")
	rootTraceID := rootSpan.SpanContext().TraceID()
	text := "hi"
	_, err = infClient.Generate(rootCtx, &inferencev1.GenerateRequest{
		RequestId: "req-1",
		Model:     "mock",
		Messages:  []*inferencev1.Message{{Role: "user", Content: &text}},
		MaxTokens: 16,
	})
	rootSpan.End()
	if err != nil {
		t.Fatalf("Generate error = %v", err)
	}

	ended := recorder.Ended()
	if len(ended) < 4 {
		t.Fatalf("expected at least 4 spans (gateway root + grpc client + grpc server + worker executor), got %d", len(ended))
	}
	var foundWorkerExec bool
	for _, sp := range ended {
		if sp.SpanContext().TraceID() != rootTraceID {
			t.Fatalf("span %q TraceID = %s, want %s", sp.Name(), sp.SpanContext().TraceID(), rootTraceID)
		}
		if sp.Name() == "worker.executor.generate" {
			foundWorkerExec = true
			if !sp.Parent().IsValid() {
				t.Fatal("worker.executor.generate missing valid parent span")
			}
		}
	}
	if !foundWorkerExec {
		t.Fatal("missing worker.executor.generate span")
	}
}

func TestTracingUnavailableBackendDoesNotBlockInferenceAndShutdownBounded(t *testing.T) {
	// D3-T15 / D3-T17：OTLP 后端不可用时推理主链路不阻塞，且 Shutdown 在有界预算内返回。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen temp port: %v", err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	prevTP := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(prevTP) })

	shutdown, err := InitTracing(context.Background(), TracingConfig{
		Enabled:      true,
		OTLPEndpoint: deadAddr,
		ServiceName:  "infergate-test",
		SampleRatio:  1.0,
	})
	if err != nil {
		t.Fatalf("InitTracing() error = %v", err)
	}

	start := time.Now()
	_, sp := Tracer().Start(context.Background(), "fast.op")
	sp.End()
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("span creation/end blocked %v when collector is unreachable", elapsed)
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	shutStart := time.Now()
	_ = shutdown(shutCtx)
	if elapsed := time.Since(shutStart); elapsed > time.Second {
		t.Fatalf("tracing shutdown took %v, expected bounded exit", elapsed)
	}
}

func TestInitTracingDisabledNoop(t *testing.T) {
	// D3-T14：默认关闭时不连接收集器、不产生可记录 Span，返回的 shutdown 可安全调用且不报错。
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTextMapPropagator(prevProp) })

	shutdown, err := InitTracing(context.Background(), TracingConfig{
		Enabled:      false,
		OTLPEndpoint: "127.0.0.1:1",
		ServiceName:  "infergate-disabled",
		SampleRatio:  1.0,
	})
	if err != nil {
		t.Fatalf("InitTracing(disabled) error = %v", err)
	}
	if shutdown == nil {
		t.Fatal("InitTracing(disabled) returned nil shutdown")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("disabled shutdown() error = %v", err)
	}
	_, span := Tracer().Start(context.Background(), "disabled.op")
	if span.IsRecording() {
		t.Fatal("disabled tracing must not create recording spans")
	}
	span.End()
	if _, ok := otel.GetTextMapPropagator().(propagation.TraceContext); !ok {
		t.Fatalf("propagator = %T, want propagation.TraceContext", otel.GetTextMapPropagator())
	}
}
