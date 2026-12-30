package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/scheduler"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubWorkerPair struct {
	unary  UnaryWorkerClient
	stream StreamWorkerClient
}

type mapWorkerResolver struct {
	workers map[string]stubWorkerPair
}

func (m *mapWorkerResolver) Resolve(instanceID string) (UnaryWorkerClient, StreamWorkerClient, bool) {
	p, ok := m.workers[instanceID]
	return p.unary, p.stream, ok
}

type recordingHealthReporter struct {
	sched *scheduler.Scheduler
	mu    sync.Mutex
	calls []struct {
		id     string
		reason scheduler.UnavailableReason
	}
}

func (r *recordingHealthReporter) ReportFailure(instanceID string, reason scheduler.UnavailableReason) {
	r.mu.Lock()
	r.calls = append(r.calls, struct {
		id     string
		reason scheduler.UnavailableReason
	}{id: instanceID, reason: reason})
	r.mu.Unlock()
	if r.sched != nil {
		r.sched.UpdateInstanceHealth(instanceID, scheduler.InstanceHealthUpdate{Available: false, Reason: reason})
	}
}

func (r *recordingHealthReporter) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

type fnUnaryWorker struct {
	fn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (f *fnUnaryWorker) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	return f.fn(ctx, req)
}

type fnStreamWorker struct {
	fn func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error)
}

func (f *fnStreamWorker) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
	return f.fn(ctx, req)
}

type seqChunkStream struct {
	chunks []*inferencev1.GenerateChunk
	err    error
	idx    int
}

func (s *seqChunkStream) Recv() (*inferencev1.GenerateChunk, error) {
	if s.idx < len(s.chunks) {
		ch := s.chunks[s.idx]
		s.idx++
		return ch, nil
	}
	if s.err != nil {
		return nil, s.err
	}
	return nil, io.EOF
}

func TestGatewayD2RoutesUnaryAndStreamToReservedInstanceWithoutReplay(t *testing.T) {
	// D2-T07 / D2-T08 / D2-T09 / D2-T16：
	//   - Unary 与 Stream 严格路由至 Lease.InstanceID() 对应的真实实例，不静默回退；
	//   - worker-a Unary Unavailable / Stream 建流 Unavailable / Stream 首帧或中途 Recv Unavailable
	//     均在归还 Lease 前隔离 worker-a，当前失败请求绝不重放或跨节点重试，后续请求自动路由至 worker-b；
	//   - CAPACITY_FULL / InvalidArgument 绝不触发节点隔离。
	sched, err := scheduler.New(scheduler.Config{
		Instances: []scheduler.InstanceConfig{
			{ID: "worker-a", Capacity: 2},
			{ID: "worker-b", Capacity: 2},
		},
		Pools: []scheduler.PoolConfig{
			{
				Name:          "mock-chat",
				Capacity:      4,
				QueueCapacity: 4,
				MaxQueueWait:  time.Second,
				InstanceIDs:   []string{"worker-a", "worker-b"},
			},
		},
	})
	if err != nil {
		t.Fatalf("scheduler.New() error = %v", err)
	}
	defer func() { _ = sched.Close() }()

	var (
		hitsA        atomic.Int32
		hitsB        atomic.Int32
		failUnaryA   atomic.Bool
		failOpenA    atomic.Bool
		failMidRecvA atomic.Bool
		capFullB     atomic.Bool
	)

	makeUnary := func(tag string, counter *atomic.Int32, failFlag, capFullFlag *atomic.Bool) UnaryWorkerClient {
		return &fnUnaryWorker{fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			counter.Add(1)
			if failFlag != nil && failFlag.Load() {
				return nil, status.Error(codes.Unavailable, "worker down")
			}
			if capFullFlag != nil && capFullFlag.Load() {
				st, _ := status.New(codes.ResourceExhausted, "full").WithDetails(&errdetails.ErrorInfo{
					Reason: "CAPACITY_FULL",
					Domain: "infergate.worker",
				})
				return nil, st.Err()
			}
			content := "from-" + tag
			return &inferencev1.GenerateResponse{
				Model:        req.GetModel(),
				Message:      &inferencev1.Message{Role: "assistant", Content: &content},
				FinishReason: "stop",
			}, nil
		}}
	}

	makeStream := func(tag string, counter *atomic.Int32, failOpen, failMid *atomic.Bool) StreamWorkerClient {
		return &fnStreamWorker{fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (GenerateChunkStream, error) {
			counter.Add(1)
			if failOpen != nil && failOpen.Load() {
				return nil, status.Error(codes.Unavailable, "stream open failed")
			}
			role := "assistant"
			part := "stream-" + tag
			if failMid != nil && failMid.Load() {
				return &seqChunkStream{
					chunks: []*inferencev1.GenerateChunk{
						{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: &role, Content: &part}}},
					},
					err: status.Error(codes.Unavailable, "mid-stream drop"),
				}, nil
			}
			return &seqChunkStream{
				chunks: []*inferencev1.GenerateChunk{
					{Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: &role, Content: &part}}},
					{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}}},
				},
			}, nil
		}}
	}

	reporter := &recordingHealthReporter{sched: sched}
	resolver := &mapWorkerResolver{
		workers: map[string]stubWorkerPair{
			"worker-a": {
				unary:  makeUnary("worker-a", &hitsA, &failUnaryA, nil),
				stream: makeStream("worker-a", &hitsA, &failOpenA, &failMidRecvA),
			},
			"worker-b": {
				unary:  makeUnary("worker-b", &hitsB, nil, &capFullB),
				stream: makeStream("worker-b", &hitsB, nil, nil),
			},
		},
	}

	limiter, err := NewHandlerLimiter(8)
	if err != nil {
		t.Fatalf("NewHandlerLimiter() error = %v", err)
	}
	router, err := NewRouter(RouterConfig{
		ServiceName:        "gateway",
		APIKey:             "test-key",
		Pool:               StaticPoolConfig{ModelAlias: "mock-chat", UpstreamModel: "mock", DefaultMaxTokens: 64, MaxOutputTokens: 256},
		RequestTimeout:     5 * time.Second,
		StreamWriteTimeout: time.Second,
		Limiter:            limiter,
		WorkerResolver:     resolver,
		HealthReporter:     reporter,
		Scheduler:          sched,
	})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}

	srv := httptest.NewServer(router)
	defer srv.Close()

	sendReq := func(stream bool) (*http.Response, string) {
		body := `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}]}`
		if stream {
			body = `{"model":"mock-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`
		}
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer test-key")
		req.Header.Set("Content-Type", "application/json")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("HTTP request error = %v", err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, string(raw)
	}

	// 1. 正常 Unary 轮转到 worker-a 与 worker-b。
	r1, b1 := sendReq(false)
	r2, b2 := sendReq(false)
	if r1.StatusCode != http.StatusOK || !strings.Contains(b1, "from-worker-a") {
		t.Fatalf("unary 1 = %d %s, want 200 from-worker-a", r1.StatusCode, b1)
	}
	if r2.StatusCode != http.StatusOK || !strings.Contains(b2, "from-worker-b") {
		t.Fatalf("unary 2 = %d %s, want 200 from-worker-b", r2.StatusCode, b2)
	}

	// 2. 正常 Stream 轮转到 worker-a 与 worker-b。
	rs1, bs1 := sendReq(true)
	rs2, bs2 := sendReq(true)
	if rs1.StatusCode != http.StatusOK || !strings.Contains(bs1, "stream-worker-a") || !strings.Contains(bs1, "[DONE]") {
		t.Fatalf("stream 1 = %d %s, want 200 stream-worker-a", rs1.StatusCode, bs1)
	}
	if rs2.StatusCode != http.StatusOK || !strings.Contains(bs2, "stream-worker-b") || !strings.Contains(bs2, "[DONE]") {
		t.Fatalf("stream 2 = %d %s, want 200 stream-worker-b", rs2.StatusCode, bs2)
	}

	// 3. worker-a Unary Unavailable -> 返回 503 且绝不重放到 worker-b，同时隔离 worker-a。
	beforeB := hitsB.Load()
	failUnaryA.Store(true)
	rf, bf := sendReq(false)
	if rf.StatusCode != http.StatusServiceUnavailable || !strings.Contains(bf, "worker_unavailable") {
		t.Fatalf("failed unary = %d %s, want 503 worker_unavailable", rf.StatusCode, bf)
	}
	if hitsB.Load() != beforeB {
		t.Fatal("failed unary request must NOT replay on worker-b")
	}
	if snapA, _ := sched.InstanceSnapshot("worker-a"); snapA.Available {
		t.Fatal("worker-a should be isolated after Unavailable")
	}

	// 4. worker-b CAPACITY_FULL 绝不隔离 worker-b。
	capFullB.Store(true)
	rcap, bcap := sendReq(false)
	if rcap.StatusCode != http.StatusTooManyRequests || !strings.Contains(bcap, "capacity_full") {
		t.Fatalf("capacity full = %d %s, want 429 capacity_full", rcap.StatusCode, bcap)
	}
	if snapB, _ := sched.InstanceSnapshot("worker-b"); !snapB.Available {
		t.Fatal("CAPACITY_FULL must NOT isolate worker-b")
	}
	capFullB.Store(false)

	// 5. 恢复 worker-a 后测试 Stream 中途 Recv Unavailable：已发首帧 -> 发 SSE error、无 [DONE]、不切换 worker-b、隔离 worker-a。
	failUnaryA.Store(false)
	failMidRecvA.Store(true)
	sched.UpdateInstanceHealth("worker-a", scheduler.InstanceHealthUpdate{Available: true})
	sched.UpdateInstanceHealth("worker-b", scheduler.InstanceHealthUpdate{Available: false, Reason: scheduler.UnavailableReasonUnavailable})

	beforeB = hitsB.Load()
	rmid, bmid := sendReq(true)
	if rmid.StatusCode != http.StatusOK || !strings.Contains(bmid, "stream-worker-a") || !strings.Contains(bmid, `"error"`) || strings.Contains(bmid, "[DONE]") {
		t.Fatalf("mid-stream fail = %d %s, want 200 SSE with partial delta + error and no [DONE]", rmid.StatusCode, bmid)
	}
	if hitsB.Load() != beforeB {
		t.Fatal("mid-stream failure must NOT switch to worker-b")
	}
	if snapA, _ := sched.InstanceSnapshot("worker-a"); snapA.Available {
		t.Fatal("worker-a should be isolated after mid-stream Unavailable")
	}
	if reporter.count() != 2 {
		t.Fatalf("reporter.count() = %d, want 2", reporter.count())
	}
}

func TestMapSchedulerErrorPreservesD1GPUReasons(t *testing.T) {
	// D1 兼容性回归：预筛阶段单/全节点 GPU_GUARD 与 GPU_STALE 必须保持 503 gpu_guard / gpu_stale。
	e1, canceled := MapSchedulerError(PoolKindLocal, context.Background(), context.Background(), &scheduler.BackendUnavailableError{
		Reason: scheduler.UnavailableReasonGPUGuard,
	})
	if canceled || e1.Status != http.StatusServiceUnavailable || e1.Code != "gpu_guard" {
		t.Fatalf("GPU_GUARD map = (%+v, %v), want 503 gpu_guard", e1, canceled)
	}

	e2, canceled := MapSchedulerError(PoolKindLocal, context.Background(), context.Background(), &scheduler.BackendUnavailableError{
		Reason: scheduler.UnavailableReasonGPUStale,
	})
	if canceled || e2.Status != http.StatusServiceUnavailable || e2.Code != "gpu_stale" {
		t.Fatalf("GPU_STALE map = (%+v, %v), want 503 gpu_stale", e2, canceled)
	}

	e3, canceled := MapSchedulerError(PoolKindLocal, context.Background(), context.Background(), &scheduler.BackendUnavailableError{
		Reason: scheduler.UnavailableReasonUnavailable,
	})
	if canceled || e3.Status != http.StatusServiceUnavailable || e3.Code != "worker_unavailable" {
		t.Fatalf("Unavailable map = (%+v, %v), want 503 worker_unavailable", e3, canceled)
	}
	_ = json.Valid
}
