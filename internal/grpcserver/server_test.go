package grpcserver

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// controllableExecutor 用于并发与取消边界测试，通过 channel 精确控制执行器进入、放行与退出时机。
type controllableExecutor struct {
	fn func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (e *controllableExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	return e.fn(ctx, req)
}

type testGRPCEnv struct {
	client       inferencev1.InferenceServiceClient
	healthClient healthpb.HealthClient
	admission    *worker.Admission
	healthSrv    *health.Server
	grpcSrv      *grpc.Server
	conn         *grpc.ClientConn
}

func startTestGRPCServer(t *testing.T, maxConcurrency int, workerID string, exec worker.UnaryExecutor, opts ...Option) *testGRPCEnv {
	t.Helper()

	adm, err := worker.NewAdmission(maxConcurrency)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	srv, err := NewInferenceServer(workerID, adm, exec, opts...)
	if err != nil {
		t.Fatalf("NewInferenceServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}

	grpcSrv := grpc.NewServer()
	inferencev1.RegisterInferenceServiceServer(grpcSrv, srv)

	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthSrv.SetServingStatus(InferenceServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcSrv, healthSrv)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- grpcSrv.Serve(ln)
	}()

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		grpcSrv.Stop()
		<-serveDone
		t.Fatalf("grpc.NewClient: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		grpcSrv.Stop()
		<-serveDone
	})

	return &testGRPCEnv{
		client:       inferencev1.NewInferenceServiceClient(conn),
		healthClient: healthpb.NewHealthClient(conn),
		admission:    adm,
		healthSrv:    healthSrv,
		grpcSrv:      grpcSrv,
		conn:         conn,
	}
}

func validGenerateRequest(text string) *inferencev1.GenerateRequest {
	return &inferencev1.GenerateRequest{
		RequestId: "req-test-1",
		Model:     "mock-model",
		MaxTokens: 64,
		Messages: []*inferencev1.Message{
			{Role: "user", Content: proto.String(text)},
		},
	}
}

func extractErrorInfoReason(t *testing.T, err error) string {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("error %v is not a gRPC status error", err)
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	t.Fatalf("gRPC status %v missing google.rpc.ErrorInfo detail", st)
	return ""
}

// TestSaturatedWorkerRemainsAccepting 对应 ROADMAP v1.0.1 回归测试索引：
// 验证 max_concurrency=4、active_requests=4 满载场景下：
//   - GetStatus 报告 active_requests=4 且 accepting_requests=true；
//   - 标准 Health 报告 SERVING；
//   - 第 5 个 Generate 不等待且立即返回 ResourceExhausted + ErrorInfo.reason=CAPACITY_FULL；
//   - 第 5 个请求未进入执行器；
//   - 释放 1 个名额后新请求立即执行；全部结束后 active_requests 归零。
func TestSaturatedWorkerRemainsAccepting(t *testing.T) {
	const capacity = 4

	var enteredCount atomic.Int32
	enteredCh := make(chan int, 16)
	releaseSlots := make([]chan struct{}, capacity)
	for i := range releaseSlots {
		releaseSlots[i] = make(chan struct{})
	}
	var releaseIdx atomic.Int32

	exec := &controllableExecutor{
		fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			n := int(enteredCount.Add(1))
			enteredCh <- n
			slot := int(releaseIdx.Add(1)) - 1
			if slot < len(releaseSlots) {
				select {
				case <-releaseSlots[slot]:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				FinishReason: "stop",
				Message: &inferencev1.Message{
					Role:    "assistant",
					Content: proto.String("ok"),
				},
			}, nil
		},
	}

	env := startTestGRPCServer(t, capacity, "worker-sat-1", exec)

	// 1. 发起 4 个在途 Generate 请求占满容量。
	type callRes struct {
		resp *inferencev1.GenerateResponse
		err  error
	}
	inFlightDone := make(chan callRes, capacity)
	for i := 0; i < capacity; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := env.client.Generate(ctx, validGenerateRequest("hold"))
			inFlightDone <- callRes{resp: resp, err: err}
		}()
	}

	t.Cleanup(func() {
		for _, ch := range releaseSlots {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
	})

	for i := 0; i < capacity; i++ {
		select {
		case <-enteredCh:
		case res := <-inFlightDone:
			t.Fatalf("in-flight request returned early before saturating worker: %v", res.err)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for in-flight request %d/%d to enter executor", i+1, capacity)
		}
	}

	// 2. 满载时 GetStatus 必须报告 active=4 且 accepting_requests=true。
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	stResp, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus() unexpected error: %v", err)
	}
	if stResp.ActiveRequests != capacity || stResp.MaxConcurrency != capacity || !stResp.AcceptingRequests {
		t.Fatalf("GetStatus() = %+v, want active=%d max=%d accepting=true", stResp, capacity, capacity)
	}

	// 3. 满载时标准 gRPC Health 必须保持 SERVING（满载不等于故障节点）。
	for _, svc := range []string{"", InferenceServiceName} {
		hResp, err := env.healthClient.Check(ctx, &healthpb.HealthCheckRequest{Service: svc})
		if err != nil {
			t.Fatalf("Health.Check(%q) unexpected error: %v", svc, err)
		}
		if hResp.Status != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("Health.Check(%q) = %v, want SERVING", svc, hResp.Status)
		}
	}

	// 4. 第 5 个 Generate 必须立即返回 ResourceExhausted + CAPACITY_FULL，且不得进入执行器。
	fifthCtx, fifthCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer fifthCancel()
	_, err = env.client.Generate(fifthCtx, validGenerateRequest("fifth"))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("5th Generate status code = %v (err=%v), want ResourceExhausted", status.Code(err), err)
	}
	if reason := extractErrorInfoReason(t, err); reason != ErrorReasonCapacityFull {
		t.Fatalf("5th Generate ErrorInfo.reason = %q, want %q", reason, ErrorReasonCapacityFull)
	}
	if got := enteredCount.Load(); got != capacity {
		t.Fatalf("executor enteredCount = %d, want %d (5th request must not enter executor)", got, capacity)
	}

	// 5. 释放 1 个名额后，第 6 个请求必须能够立即执行并成功返回。
	close(releaseSlots[0])
	select {
	case res := <-inFlightDone:
		if res.err != nil {
			t.Fatalf("released in-flight request failed: %v", res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for released request #1 to finish")
	}

	sixthCtx, sixthCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer sixthCancel()
	sixthResp, err := env.client.Generate(sixthCtx, validGenerateRequest("sixth"))
	if err != nil {
		t.Fatalf("6th Generate after slot release failed: %v", err)
	}
	if sixthResp.FinishReason != "stop" {
		t.Fatalf("6th Generate finish_reason = %q, want stop", sixthResp.FinishReason)
	}

	// 6. 释放其余 3 个名额，验证全部结束后 active_requests 归零。
	for i := 1; i < capacity; i++ {
		close(releaseSlots[i])
	}
	for i := 1; i < capacity; i++ {
		select {
		case res := <-inFlightDone:
			if res.err != nil {
				t.Fatalf("in-flight request #%d failed: %v", i+1, res.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for in-flight request #%d", i+1)
		}
	}

	finalStatus, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("final GetStatus() error: %v", err)
	}
	if finalStatus.ActiveRequests != 0 {
		t.Fatalf("final active_requests = %d, want 0", finalStatus.ActiveRequests)
	}
}

func TestGenerateValidationErrorsAndExecutorNeverCalled(t *testing.T) {
	// 触发条件：向 Generate 发送非法参数（缺 model、空 messages、非法 max_tokens、缺失 user content）。
	// 可观察结果：均返回 codes.InvalidArgument，不占用名额，且请求层校验拦截的用例不进入执行器。
	var called atomic.Int32
	mockExec, err := backend.NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor: %v", err)
	}
	spyExec := &spyValidatingExecutor{
		inner: mockExec,
		onCall: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			called.Add(1)
			return mockExec.Generate(ctx, req)
		},
	}

	env := startTestGRPCServer(t, 2, "worker-val-1", spyExec)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	invalidCases := []struct {
		name string
		req  *inferencev1.GenerateRequest
	}{
		{
			name: "缺少 model",
			req: &inferencev1.GenerateRequest{
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			},
		},
		{
			name: "空 messages",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
			},
		},
		{
			name: "max_tokens 为 0",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 0,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			},
		},
		{
			name: "max_tokens 为负数",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: -10,
				Messages:  []*inferencev1.Message{{Role: "user", Content: proto.String("hi")}},
			},
		},
		{
			name: "Mock 无法处理的无 content user 消息",
			req: &inferencev1.GenerateRequest{
				Model:     "m",
				MaxTokens: 16,
				Messages:  []*inferencev1.Message{{Role: "user", Content: nil}},
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			before := called.Load()
			_, err := env.client.Generate(ctx, tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("Generate() code = %v (err=%v), want InvalidArgument", status.Code(err), err)
			}
			if called.Load() != before {
				t.Fatalf("executor was called %d -> %d for invalid request", before, called.Load())
			}
			st, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
			if err != nil {
				t.Fatalf("GetStatus: %v", err)
			}
			if st.ActiveRequests != 0 {
				t.Fatalf("active_requests = %d after invalid request, want 0", st.ActiveRequests)
			}
		})
	}
}

// spyValidatingExecutor 包装真实的 MockExecutor，同时透传可选校验接口以观测非法请求是否绕过校验进入了 Generate。
type spyValidatingExecutor struct {
	inner  *backend.MockExecutor
	onCall func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (s *spyValidatingExecutor) Validate(req *inferencev1.GenerateRequest) error {
	return s.inner.Validate(req)
}

func (s *spyValidatingExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if s.onCall != nil {
		return s.onCall(ctx, req)
	}
	return s.inner.Generate(ctx, req)
}

func TestGenerateMockSemanticValidationBeforeAdmission(t *testing.T) {
	// P1-03 回归测试：验证 Mock 专有输入校验发生在容量准入之前。
	// 场景：
	//   1. 仅含 system 消息的请求；
	//   2. 最后一条 user 消息缺失 content 的请求；
	//   3. 分别在空闲和满载状态下调用 Generate，均必须返回 InvalidArgument（而非满载时误报 ResourceExhausted），
	//      且不得进入执行器 Generate、不得改变 active_requests；
	//   4. 显式空串 "" 仍然合法并正常回显。
	mockExec, err := backend.NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor: %v", err)
	}

	var execGenerateCalls atomic.Int32
	blockSlot := make(chan struct{})
	slotEntered := make(chan struct{}, 1)
	releaseSlot := make(chan struct{})
	var relOnce sync.Once
	doRelease := func() { relOnce.Do(func() { close(releaseSlot) }) }

	spy := &spyValidatingExecutor{
		inner: mockExec,
		onCall: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			execGenerateCalls.Add(1)
			select {
			case <-blockSlot:
				slotEntered <- struct{}{}
				select {
				case <-releaseSlot:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			default:
			}
			return mockExec.Generate(ctx, req)
		},
	}

	env := startTestGRPCServer(t, 1, "worker-preval-1", spy)
	t.Cleanup(doRelease)

	invalidReqs := []struct {
		name string
		req  *inferencev1.GenerateRequest
	}{
		{
			name: "仅含 system 消息",
			req: &inferencev1.GenerateRequest{
				RequestId: "req-sys-only",
				Model:     "mock-model",
				MaxTokens: 16,
				Messages: []*inferencev1.Message{
					{Role: "system", Content: proto.String("system only")},
				},
			},
		},
		{
			name: "最后一条 user 消息缺失 content",
			req: &inferencev1.GenerateRequest{
				RequestId: "req-user-nil",
				Model:     "mock-model",
				MaxTokens: 16,
				Messages: []*inferencev1.Message{
					{Role: "user", Content: proto.String("earlier ok")},
					{Role: "user", Content: nil},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// 1. 空闲状态：非法请求返回 InvalidArgument，不进入执行器 Generate，active 保持 0。
	for _, tc := range invalidReqs {
		t.Run("空闲_"+tc.name, func(t *testing.T) {
			beforeCalls := execGenerateCalls.Load()
			_, err := env.client.Generate(ctx, tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v (err=%v), want InvalidArgument", status.Code(err), err)
			}
			if execGenerateCalls.Load() != beforeCalls {
				t.Fatalf("executor.Generate was called (%d -> %d) for invalid request", beforeCalls, execGenerateCalls.Load())
			}
			st, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
			if err != nil || st.ActiveRequests != 0 {
				t.Fatalf("GetStatus = (%+v, %v), want active=0", st, err)
			}
		})
	}

	// 2. 显式空字符串 "" 在空闲状态仍合法且原样回显。
	emptyResp, err := env.client.Generate(ctx, validGenerateRequest(""))
	if err != nil {
		t.Fatalf("explicit empty user content failed: %v", err)
	}
	if emptyResp.Message == nil || emptyResp.Message.Content == nil || *emptyResp.Message.Content != "" {
		t.Fatalf("explicit empty response = %+v, want empty string content", emptyResp)
	}

	// 3. 占满容量（max_concurrency=1）后再发送非法请求：仍必须返回 InvalidArgument 而非 ResourceExhausted。
	close(blockSlot)
	holdDone := make(chan error, 1)
	go func() {
		c, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cCancel()
		_, err := env.client.Generate(c, validGenerateRequest("hold-slot"))
		holdDone <- err
	}()

	select {
	case <-slotEntered:
	case err := <-holdDone:
		t.Fatalf("hold request exited prematurely: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hold request to saturate worker")
	}

	for _, tc := range invalidReqs {
		t.Run("满载_"+tc.name, func(t *testing.T) {
			beforeCalls := execGenerateCalls.Load()
			_, err := env.client.Generate(ctx, tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("saturated invalid request code = %v (err=%v), want InvalidArgument (not ResourceExhausted)", status.Code(err), err)
			}
			if execGenerateCalls.Load() != beforeCalls {
				t.Fatalf("executor.Generate was called while saturated (%d -> %d)", beforeCalls, execGenerateCalls.Load())
			}
			st, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
			if err != nil || st.ActiveRequests != 1 {
				t.Fatalf("GetStatus = (%+v, %v), want active=1", st, err)
			}
		})
	}

	doRelease()
	select {
	case err := <-holdDone:
		if err != nil {
			t.Fatalf("hold request failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hold request to finish")
	}
	stFinal, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil || stFinal.ActiveRequests != 0 {
		t.Fatalf("final GetStatus = (%+v, %v), want active=0", stFinal, err)
	}
}

func TestGenerateErrorMappingDrainingInternalDeadlineAndUnimplemented(t *testing.T) {
	// 覆盖结构化错误映射：
	//   - 未预期执行器错误 -> codes.Internal，且不泄露内部错误原文；
	//   - DeadlineExceeded -> codes.DeadlineExceeded；
	//   - GenerateStream -> codes.Unimplemented；
	//   - 排空状态 -> codes.Unavailable 且不进入执行器。
	t.Run("未预期执行器错误映射为 Internal 且不泄露内部细节", func(t *testing.T) {
		exec := &controllableExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				return nil, errors.New("sensitive-internal-secret-token")
			},
		}
		env := startTestGRPCServer(t, 2, "worker-err-1", exec)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		_, err := env.client.Generate(ctx, validGenerateRequest("hello"))
		if status.Code(err) != codes.Internal {
			t.Fatalf("code = %v, want Internal", status.Code(err))
		}
		if strings.Contains(err.Error(), "sensitive-internal-secret-token") {
			t.Fatalf("status error leaked internal details: %v", err)
		}
		st, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
		if err != nil || st.ActiveRequests != 0 {
			t.Fatalf("GetStatus = (%+v, %v), want active=0", st, err)
		}
	})

	t.Run("DeadlineExceeded 正确传播并归还名额", func(t *testing.T) {
		mockExec, err := backend.NewMockExecutor(5 * time.Second)
		if err != nil {
			t.Fatalf("NewMockExecutor: %v", err)
		}
		env := startTestGRPCServer(t, 2, "worker-dl-1", mockExec)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		_, err = env.client.Generate(ctx, validGenerateRequest("slow"))
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("code = %v (err=%v), want DeadlineExceeded", status.Code(err), err)
		}

		// 等待服务端归还名额（DeadlineExceeded 在客户端返回时，服务端执行器退出与释放存在微小异步窗口）。
		checkDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(checkDeadline) {
			st, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
			if err != nil {
				t.Fatalf("GetStatus: %v", err)
			}
			if st.ActiveRequests == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("worker active_requests did not return to 0 after DeadlineExceeded")
	})

	t.Run("GenerateStream 保持 Unimplemented 且排空返回 Unavailable", func(t *testing.T) {
		var called atomic.Int32
		exec := &controllableExecutor{
			fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				called.Add(1)
				return nil, nil
			},
		}
		env := startTestGRPCServer(t, 2, "worker-drain-1", exec)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		stream, err := env.client.GenerateStream(ctx, validGenerateRequest("stream"))
		if err == nil {
			_, err = stream.Recv()
		}
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("GenerateStream code = %v, want Unimplemented", status.Code(err))
		}

		env.admission.BeginDrain()
		_, err = env.client.Generate(ctx, validGenerateRequest("after-drain"))
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("Generate during drain code = %v, want Unavailable", status.Code(err))
		}
		if reason := extractErrorInfoReason(t, err); reason != ErrorReasonDraining {
			t.Fatalf("Generate during drain ErrorInfo reason = %q, want %q", reason, ErrorReasonDraining)
		}
		if called.Load() != 0 {
			t.Fatalf("executor called %d times during drain, want 0", called.Load())
		}
	})
}

func TestGenerateSlotNotReleasedUntilExecutorExits(t *testing.T) {
	// 关键并发边界回归测试：客户端取消 RPC 后，在执行器尚未真正退出前，Worker 绝不能提前归还名额；
	// 仅当执行器观察到取消并真正返回后，active_requests 才归零。
	entered := make(chan struct{})
	cancelObserved := make(chan struct{})
	allowExit := make(chan struct{})
	var exitOnce sync.Once
	letExit := func() { exitOnce.Do(func() { close(allowExit) }) }

	exec := &controllableExecutor{
		fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(entered)
			<-ctx.Done()
			close(cancelObserved)
			<-allowExit
			return nil, ctx.Err()
		},
	}

	env := startTestGRPCServer(t, 2, "worker-cancel-order", exec)
	t.Cleanup(letExit)

	callCtx, callCancel := context.WithCancel(context.Background())
	callDone := make(chan error, 1)
	go func() {
		_, err := env.client.Generate(callCtx, validGenerateRequest("cancel-me"))
		callDone <- err
	}()

	select {
	case <-entered:
	case err := <-callDone:
		t.Fatalf("Generate returned before entering executor: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for executor entry")
	}

	// 取消客户端 RPC 上下文，并等待服务端执行器实际观测到 ctx.Done()。
	callCancel()
	select {
	case <-cancelObserved:
	case <-time.After(3 * time.Second):
		t.Fatal("executor did not observe RPC context cancellation")
	}

	// 此时执行器尚未退出（阻塞在 allowExit），active_requests 必须仍为 1。
	stBefore, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus before executor exit: %v", err)
	}
	if stBefore.ActiveRequests != 1 {
		t.Fatalf("active_requests = %d while executor has not yet exited, want 1", stBefore.ActiveRequests)
	}

	// 放行执行器退出后，客户端收到 Canceled 且服务端 active_requests 归零。
	letExit()

	select {
	case err := <-callDone:
		if status.Code(err) != codes.Canceled {
			t.Fatalf("Generate code = %v, want Canceled", status.Code(err))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for canceled Generate call to finish")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stAfter, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
		if err != nil {
			t.Fatalf("GetStatus after executor exit: %v", err)
		}
		if stAfter.ActiveRequests == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("active_requests did not drop to 0 after executor exited")
}

func TestGenerateConcurrent100GoroutinesPeakAtMost4(t *testing.T) {
	// 并发压测：100 个并发 gRPC Generate 请求争抢容量 4，验证：
	//   - 执行器内实测并发峰值严格 == 4（不超过上限）；
	//   - 96 个超额请求立即收到 ResourceExhausted + CAPACITY_FULL；
	//   - 全部结束后 active_requests == 0。
	const (
		capacity = 4
		totalReq = 100
	)

	var inFlight atomic.Int32
	var peak atomic.Int32
	enteredCh := make(chan struct{}, totalReq)
	rejectedCh := make(chan error, totalReq)
	releaseAll := make(chan struct{})
	var releaseOnce sync.Once
	doRelease := func() { releaseOnce.Do(func() { close(releaseAll) }) }

	exec := &controllableExecutor{
		fn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			cur := inFlight.Add(1)
			for {
				old := peak.Load()
				if cur <= old || peak.CompareAndSwap(old, cur) {
					break
				}
			}
			enteredCh <- struct{}{}
			select {
			case <-releaseAll:
			case <-ctx.Done():
				inFlight.Add(-1)
				return nil, ctx.Err()
			}
			inFlight.Add(-1)
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				FinishReason: "stop",
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("done")},
			}, nil
		},
	}

	env := startTestGRPCServer(t, capacity, "worker-stress-1", exec)
	t.Cleanup(doRelease)

	start := make(chan struct{})
	var okCount atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < totalReq; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := env.client.Generate(ctx, validGenerateRequest("burst"))
			if err == nil {
				okCount.Add(1)
				return
			}
			rejectedCh <- err
		}()
	}

	close(start)

	for i := 0; i < capacity; i++ {
		select {
		case <-enteredCh:
		case <-time.After(5 * time.Second):
			doRelease()
			wg.Wait()
			t.Fatalf("timed out waiting for slot %d/%d to enter executor", i+1, capacity)
		}
	}

	// 在 4 个在途请求未放行前，其余 96 个请求必须全部立即被 CAPACITY_FULL 拒绝。
	for i := 0; i < totalReq-capacity; i++ {
		select {
		case err := <-rejectedCh:
			if status.Code(err) != codes.ResourceExhausted {
				doRelease()
				wg.Wait()
				t.Fatalf("rejected #%d code = %v (err=%v), want ResourceExhausted", i+1, status.Code(err), err)
			}
			if reason := extractErrorInfoReason(t, err); reason != ErrorReasonCapacityFull {
				doRelease()
				wg.Wait()
				t.Fatalf("rejected #%d reason = %q, want %q", i+1, reason, ErrorReasonCapacityFull)
			}
		case <-time.After(5 * time.Second):
			doRelease()
			wg.Wait()
			t.Fatalf("timed out waiting for immediate rejection %d/%d", i+1, totalReq-capacity)
		}
	}

	doRelease()
	wg.Wait()

	if peak.Load() != capacity {
		t.Fatalf("observed execution peak = %d, want %d", peak.Load(), capacity)
	}
	if okCount.Load() != capacity {
		t.Fatalf("okCount = %d, want %d", okCount.Load(), capacity)
	}

	st, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if st.ActiveRequests != 0 {
		t.Fatalf("final active_requests = %d, want 0", st.ActiveRequests)
	}
}

func TestGetStatusStableWorkerIDAndMockGPUFields(t *testing.T) {
	// 验证同一实例多次 GetStatus 返回稳定 worker_id、指定时钟采样时间，且 Mock 模式下 GPU 字段保持禁用与缺失。
	fixedNow := time.UnixMilli(1798358400999).UTC()
	mockExec, err := backend.NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor: %v", err)
	}
	env := startTestGRPCServer(t, 4, "worker-fixed-id", mockExec, WithClock(func() time.Time { return fixedNow }))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	st1, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus #1: %v", err)
	}
	st2, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus #2: %v", err)
	}
	if st1.WorkerId != "worker-fixed-id" || st2.WorkerId != st1.WorkerId {
		t.Fatalf("WorkerId unstable: %q vs %q", st1.WorkerId, st2.WorkerId)
	}
	if st1.StatusSampledAtUnixMs != fixedNow.UnixMilli() {
		t.Fatalf("StatusSampledAtUnixMs = %d, want %d", st1.StatusSampledAtUnixMs, fixedNow.UnixMilli())
	}
	if st1.GpuGuardEnabled || st1.GpuGuardState != inferencev1.GpuGuardState_GPU_GUARD_STATE_DISABLED {
		t.Fatalf("GPU fields = (enabled=%v, state=%v), want (false, DISABLED)", st1.GpuGuardEnabled, st1.GpuGuardState)
	}
	if st1.GpuMemoryUsedBytes != nil || st1.GpuMemoryTotalBytes != nil || st1.GpuSampledAtUnixMs != nil {
		t.Fatalf("Mock GPU optional fields must stay nil: used=%v total=%v sampled=%v",
			st1.GpuMemoryUsedBytes, st1.GpuMemoryTotalBytes, st1.GpuSampledAtUnixMs)
	}
}
