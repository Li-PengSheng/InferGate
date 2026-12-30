package grpcserver

import (
	"context"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/observability"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func gatherWorkerMetrics(t *testing.T, m *observability.WorkerMetrics) map[string]*dto.MetricFamily {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather() error = %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(mfs))
	for _, mf := range mfs {
		out[mf.GetName()] = mf
	}
	return out
}

func workerRejectedCount(mf *dto.MetricFamily, operation, reason string) float64 {
	if mf == nil {
		return 0
	}
	for _, metric := range mf.GetMetric() {
		var op, rs string
		for _, lp := range metric.GetLabel() {
			switch lp.GetName() {
			case "operation":
				op = lp.GetValue()
			case "reason":
				rs = lp.GetValue()
			}
		}
		if op == operation && rs == reason {
			return metric.GetCounter().GetValue()
		}
	}
	return 0
}

func TestGenerateMetricsWorkerRejectionLabelsAndReasons(t *testing.T) {
	// D3-T12 / P2-01 回归：worker_rejected_total 同时携带 operation 与 reason 标签，
	// 校验失败记 invalid_argument（unary/stream），准入满载记 capacity_full。
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	exec := &controllableDualExecutor{
		unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return &inferencev1.GenerateResponse{
					Model:        req.Model,
					Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("ok")},
					FinishReason: "stop",
				}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		},
	}
	m, err := observability.NewWorkerMetrics(true, nil)
	if err != nil {
		t.Fatalf("NewWorkerMetrics: %v", err)
	}
	env := startTestGRPCServer(t, 1, "worker-metrics", exec, WithMetrics(m))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	invalidReq := &inferencev1.GenerateRequest{RequestId: "req-invalid", MaxTokens: 16}
	if _, err := env.client.Generate(ctx, invalidReq); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unary invalid code = %v, want InvalidArgument", status.Code(err))
	}
	st, err := env.client.GenerateStream(ctx, invalidReq)
	if err == nil {
		_, err = st.Recv()
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("stream invalid code = %v, want InvalidArgument", status.Code(err))
	}

	// 占满唯一执行名额后，第二个合法请求因 Worker 本地硬上限被拒绝。
	firstDone := make(chan error, 1)
	go func() {
		_, err := env.client.Generate(ctx, validGenerateRequest("occupy"))
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first unary request did not enter executor")
	}
	if _, err := env.client.Generate(ctx, validGenerateRequest("overload")); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("saturated unary code = %v, want ResourceExhausted", status.Code(err))
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first unary request failed: %v", err)
	}

	byName := gatherWorkerMetrics(t, m)
	mf := byName["worker_rejected_total"]
	if got := workerRejectedCount(mf, "unary", "invalid_argument"); got != 1 {
		t.Fatalf("worker_rejected_total{unary,invalid_argument} = %v, want 1", got)
	}
	if got := workerRejectedCount(mf, "stream", "invalid_argument"); got != 1 {
		t.Fatalf("worker_rejected_total{stream,invalid_argument} = %v, want 1", got)
	}
	if got := workerRejectedCount(mf, "unary", "capacity_full"); got != 1 {
		t.Fatalf("worker_rejected_total{unary,capacity_full} = %v, want 1", got)
	}
}
