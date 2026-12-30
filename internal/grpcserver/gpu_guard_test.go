package grpcserver

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/gpuguard"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type mockServerStream struct {
	grpc.ServerStream
	ctx    context.Context
	chunks []*inferencev1.GenerateChunk
}

func newMockServerStream(ctx context.Context) *mockServerStream {
	return &mockServerStream{ctx: ctx}
}

func (m *mockServerStream) Context() context.Context     { return m.ctx }
func (m *mockServerStream) SetHeader(metadata.MD) error  { return nil }
func (m *mockServerStream) SendHeader(metadata.MD) error { return nil }
func (m *mockServerStream) SetTrailer(metadata.MD)       {}
func (m *mockServerStream) SendMsg(any) error            { return nil }
func (m *mockServerStream) RecvMsg(any) error            { return nil }
func (m *mockServerStream) Send(c *inferencev1.GenerateChunk) error {
	m.chunks = append(m.chunks, c)
	return nil
}

type gpuTestExecutor struct {
	calls     atomic.Int32
	enteredCh chan struct{}
	releaseCh chan struct{}
}

func (e *gpuTestExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	e.calls.Add(1)
	if e.enteredCh != nil {
		select {
		case <-e.enteredCh:
		default:
			close(e.enteredCh)
		}
	}
	if e.releaseCh != nil {
		select {
		case <-e.releaseCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	out := "ok"
	return &inferencev1.GenerateResponse{
		Model:        req.GetModel(),
		Message:      &inferencev1.Message{Role: "assistant", Content: &out},
		FinishReason: "stop",
	}, nil
}

func (e *gpuTestExecutor) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
	e.calls.Add(1)
	role := "assistant"
	text := "stream-ok"
	if err := emit(&inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Delta{
			Delta: &inferencev1.DeltaChunk{Role: &role, Content: &text},
		},
	}); err != nil {
		return err
	}
	return emit(&inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Final{
			Final: &inferencev1.FinalChunk{FinishReason: "stop"},
		},
	})
}

func assertResourceExhaustedReason(t *testing.T, err error, wantReason string) {
	t.Helper()
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("gRPC code = %v (err=%v), want ResourceExhausted", status.Code(err), err)
	}
	st := status.Convert(err)
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			if info.GetReason() != wantReason {
				t.Fatalf("ErrorInfo.reason = %q, want %q", info.GetReason(), wantReason)
			}
			return
		}
	}
	t.Fatalf("ResourceExhausted missing ErrorInfo (details=%v)", st.Details())
}

func gpuSampleReq() *inferencev1.GenerateRequest {
	text := "hello"
	return &inferencev1.GenerateRequest{
		RequestId: "req-gpu-test",
		Model:     "llama3",
		Messages:  []*inferencev1.Message{{Role: "user", Content: &text}},
		MaxTokens: 32,
	}
}

func TestInferenceServerGPUGuardUnaryStreamAndGetStatus(t *testing.T) {
	// D1-T09, D1-T10, D1-T11, D1-T13：
	//   - 无首样本（STALE）：Unary 与 Stream 均返回 ResourceExhausted(GPU_STALE)，不进执行器，GetStatus optional 字段缺失；
	//   - 显式 0 字节样本：GetStatus 保留 optional uint64(0) 存在性且 gpu_sampled_at 与 status_sampled_at 独立；
	//   - 91%（PAUSED）：Unary 与 Stream 均返回 ResourceExhausted(GPU_GUARD)，已在途请求不受影响并正常完成；
	//   - 85%（OK）：Unary 与 Stream 恢复正常执行。
	baseTime := time.Unix(1700000000, 0).UTC()
	var mu sync.Mutex
	curTime := baseTime
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		mu.Lock()
		curTime = curTime.Add(d)
		mu.Unlock()
	}

	guard := gpuguard.NewGuard(gpuguard.WithClock(clock))
	adm, err := worker.NewAdmission(2, worker.WithGPUGuard(guard))
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	exec := &gpuTestExecutor{}
	srv, err := NewInferenceServer("worker-gpu-1", adm, exec, WithClock(clock))
	if err != nil {
		t.Fatalf("NewInferenceServer: %v", err)
	}

	// 1. 无首样本（STALE）
	st, err := srv.GetStatus(context.Background(), &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus(stale): %v", err)
	}
	if !st.GpuGuardEnabled || st.GpuGuardState != inferencev1.GpuGuardState_GPU_GUARD_STATE_STALE || st.AcceptingRequests {
		t.Fatalf("GetStatus(stale) = %+v", st)
	}
	if st.GpuMemoryUsedBytes != nil || st.GpuMemoryTotalBytes != nil || st.GpuSampledAtUnixMs != nil {
		t.Fatalf("optional GPU fields must be nil before first sample: %+v", st)
	}

	_, err = srv.Generate(context.Background(), gpuSampleReq())
	assertResourceExhaustedReason(t, err, ErrorReasonGPUStale)

	streamRec := newMockServerStream(context.Background())
	err = srv.GenerateStream(gpuSampleReq(), streamRec)
	assertResourceExhaustedReason(t, err, ErrorReasonGPUStale)
	if exec.calls.Load() != 0 {
		t.Fatalf("executor called %d times while STALE, want 0", exec.calls.Load())
	}

	// 2. 显式 0 字节样本：验证 optional 0 存在性与 status_sampled_at / gpu_sampled_at 独立。
	if err := guard.RecordSample(gpuguard.Sample{UsedBytes: 0, TotalBytes: 16 << 30}); err != nil {
		t.Fatalf("RecordSample(0): %v", err)
	}
	gpuSampledMs := baseTime.UnixMilli()
	advance(2 * time.Second)
	statusSampledMs := clock().UnixMilli()

	st, err = srv.GetStatus(context.Background(), &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus(0 bytes): %v", err)
	}
	if st.GpuGuardState != inferencev1.GpuGuardState_GPU_GUARD_STATE_OK || !st.AcceptingRequests {
		t.Fatalf("GetStatus(0 bytes) state=%v accepting=%v", st.GpuGuardState, st.AcceptingRequests)
	}
	if st.GpuMemoryUsedBytes == nil || *st.GpuMemoryUsedBytes != 0 {
		t.Fatalf("GpuMemoryUsedBytes = %v, want non-nil 0", st.GpuMemoryUsedBytes)
	}
	if st.GpuMemoryTotalBytes == nil || *st.GpuMemoryTotalBytes != 16<<30 {
		t.Fatalf("GpuMemoryTotalBytes = %v, want %d", st.GpuMemoryTotalBytes, uint64(16<<30))
	}
	if st.GpuSampledAtUnixMs == nil || *st.GpuSampledAtUnixMs != gpuSampledMs {
		t.Fatalf("GpuSampledAtUnixMs = %v, want %d", st.GpuSampledAtUnixMs, gpuSampledMs)
	}
	if st.StatusSampledAtUnixMs != statusSampledMs || st.StatusSampledAtUnixMs == *st.GpuSampledAtUnixMs {
		t.Fatalf("StatusSampledAtUnixMs = %d must be independent from GpuSampledAtUnixMs = %d",
			st.StatusSampledAtUnixMs, *st.GpuSampledAtUnixMs)
	}

	// 3. 在途请求进入执行器后，显存升至 91%（PAUSED）：在途请求继续完成，新 Unary/Stream 返回 GPU_GUARD。
	exec.enteredCh = make(chan struct{})
	exec.releaseCh = make(chan struct{})
	inFlightDone := make(chan error, 1)
	go func() {
		_, err := srv.Generate(context.Background(), gpuSampleReq())
		inFlightDone <- err
	}()
	select {
	case <-exec.enteredCh:
	case <-time.After(time.Second):
		t.Fatal("in-flight request did not enter executor")
	}

	advance(time.Second)
	if err := guard.RecordSample(gpuguard.Sample{UsedBytes: 910, TotalBytes: 1000}); err != nil {
		t.Fatalf("RecordSample(91%%): %v", err)
	}

	// 新请求被 GPU_GUARD 拒绝，不进入执行器。
	_, err = srv.Generate(context.Background(), gpuSampleReq())
	assertResourceExhaustedReason(t, err, ErrorReasonGPUGuard)

	streamRec2 := newMockServerStream(context.Background())
	err = srv.GenerateStream(gpuSampleReq(), streamRec2)
	assertResourceExhaustedReason(t, err, ErrorReasonGPUGuard)

	// 放行在途请求，必须正常成功并归还名额。
	close(exec.releaseCh)
	select {
	case err := <-inFlightDone:
		if err != nil {
			t.Fatalf("in-flight request failed after subsequent GPU pause: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("in-flight request did not finish")
	}
	if adm.Snapshot().ActiveRequests != 0 {
		t.Fatalf("active_requests = %d, want 0", adm.Snapshot().ActiveRequests)
	}

	// 4. 显存回落至 85%：Unary 与 Stream 恢复成功。
	exec.enteredCh = nil
	exec.releaseCh = nil
	advance(time.Second)
	if err := guard.RecordSample(gpuguard.Sample{UsedBytes: 850, TotalBytes: 1000}); err != nil {
		t.Fatalf("RecordSample(85%%): %v", err)
	}
	if _, err := srv.Generate(context.Background(), gpuSampleReq()); err != nil {
		t.Fatalf("Generate after recovery: %v", err)
	}
	streamRec3 := newMockServerStream(context.Background())
	if err := srv.GenerateStream(gpuSampleReq(), streamRec3); err != nil {
		t.Fatalf("GenerateStream after recovery: %v", err)
	}
	if len(streamRec3.chunks) != 2 {
		t.Fatalf("stream chunks = %d, want 2", len(streamRec3.chunks))
	}
}
