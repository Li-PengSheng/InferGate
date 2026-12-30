package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"github.com/Li-PengSheng/InferGate/internal/backend"
	"github.com/Li-PengSheng/InferGate/internal/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// controllableDualExecutor 同时实现 UnaryExecutor 与 StreamExecutor，便于精确固定流式与 Unary 共享准入的并发时序。
type controllableDualExecutor struct {
	unaryFn  func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
	streamFn func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error
	validFn  func(req *inferencev1.GenerateRequest) error
}

func (e *controllableDualExecutor) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if e.unaryFn != nil {
		return e.unaryFn(ctx, req)
	}
	return &inferencev1.GenerateResponse{
		Model:        req.Model,
		Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("unary-ok")},
		FinishReason: "stop",
	}, nil
}

func (e *controllableDualExecutor) GenerateStream(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
	if e.streamFn != nil {
		return e.streamFn(ctx, req, emit)
	}
	if err := emit(&inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant")}},
	}); err != nil {
		return err
	}
	return emit(&inferencev1.GenerateChunk{
		Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
	})
}

func (e *controllableDualExecutor) Validate(req *inferencev1.GenerateRequest) error {
	if e.validFn != nil {
		return e.validFn(req)
	}
	return nil
}

func TestGenerateStreamMockMultiFrameUTF8AndEOF(t *testing.T) {
	// 触发条件：通过真实 loopback gRPC 调用 GenerateStream，传入中文、Emoji 与换行文本。
	// 可观察结果：收到 role 帧、多个合法 UTF-8 内容分片、唯一 final 帧，随后读到正常 io.EOF，名额归零。
	mockExec, err := backend.NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor: %v", err)
	}
	env := startTestGRPCServer(t, 2, "worker-stream-1", mockExec)

	rawText := "  你好，InferGate！\n第二行 🚀🔥\r\n第三行  "
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	stream, err := env.client.GenerateStream(ctx, validGenerateRequest(rawText))
	if err != nil {
		t.Fatalf("GenerateStream() failed: %v", err)
	}

	var (
		gotRole  string
		gotText  string
		gotFinal *inferencev1.FinalChunk
		deltas   int
	)
	for {
		chunk, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("stream.Recv() unexpected error: %v", recvErr)
		}
		switch p := chunk.Payload.(type) {
		case *inferencev1.GenerateChunk_Delta:
			if gotFinal != nil {
				t.Fatal("received delta after final")
			}
			deltas++
			if p.Delta.Role != nil {
				gotRole = *p.Delta.Role
			}
			if p.Delta.Content != nil {
				if !utf8.ValidString(*p.Delta.Content) {
					t.Fatalf("delta content invalid UTF-8: %x", []byte(*p.Delta.Content))
				}
				gotText += *p.Delta.Content
			}
		case *inferencev1.GenerateChunk_Final:
			if gotFinal != nil {
				t.Fatal("received duplicate final")
			}
			gotFinal = p.Final
		default:
			t.Fatalf("unexpected chunk payload: %+v", chunk)
		}
	}

	if gotRole != "assistant" {
		t.Fatalf("gotRole = %q, want assistant", gotRole)
	}
	if deltas < 3 {
		t.Fatalf("deltas = %d, want at least 3 (role + multi-chunk text)", deltas)
	}
	if gotText != rawText {
		t.Fatalf("gotText = %q, want %q", gotText, rawText)
	}
	if gotFinal == nil || gotFinal.FinishReason != "stop" || gotFinal.Usage != nil {
		t.Fatalf("gotFinal = %+v, want stop with nil usage", gotFinal)
	}

	st, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil || st.ActiveRequests != 0 {
		t.Fatalf("GetStatus = (%+v, %v), want active=0", st, err)
	}
}

func TestGenerateStreamSharesAdmissionWithUnary(t *testing.T) {
	// 触发条件：Worker max_concurrency=2；1 个 Unary 与 1 个 GenerateStream 同时占用全部 2 个名额。
	// 可观察结果：
	//   - 第 3 个 Unary 与第 3 个 GenerateStream 均立即被拒（ResourceExhausted + CAPACITY_FULL）；
	//   - 满载期间 accepting_requests 仍为 true，Health 仍为 SERVING；
	//   - 两个在途请求放行结束后 active_requests 归零。
	unaryEntered := make(chan struct{})
	unaryRelease := make(chan struct{})
	streamEntered := make(chan struct{})
	streamRelease := make(chan struct{})

	exec := &controllableDualExecutor{
		unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			close(unaryEntered)
			select {
			case <-unaryRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &inferencev1.GenerateResponse{
				Model:        req.Model,
				Message:      &inferencev1.Message{Role: "assistant", Content: proto.String("u")},
				FinishReason: "stop",
			}, nil
		},
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
			close(streamEntered)
			if err := emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Role: proto.String("assistant"), Content: proto.String("s")}},
			}); err != nil {
				return err
			}
			select {
			case <-streamRelease:
			case <-ctx.Done():
				return ctx.Err()
			}
			return emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
			})
		},
	}

	env := startTestGRPCServer(t, 2, "worker-shared-adm", exec)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	unaryErrCh := make(chan error, 1)
	streamErrCh := make(chan error, 1)

	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := env.client.Generate(ctx, validGenerateRequest("unary-1"))
		unaryErrCh <- err
	}()
	go func() {
		defer wg.Done()
		st, err := env.client.GenerateStream(ctx, validGenerateRequest("stream-1"))
		if err != nil {
			streamErrCh <- err
			return
		}
		for {
			_, rErr := st.Recv()
			if errors.Is(rErr, io.EOF) {
				streamErrCh <- nil
				return
			}
			if rErr != nil {
				streamErrCh <- rErr
				return
			}
		}
	}()

	<-unaryEntered
	<-streamEntered

	statusResp, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if statusResp.ActiveRequests != 2 || !statusResp.AcceptingRequests {
		t.Fatalf("saturated GetStatus = %+v, want active=2 accepting=true", statusResp)
	}
	hResp, err := env.healthClient.Check(ctx, &healthpb.HealthCheckRequest{Service: InferenceServiceName})
	if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Health = (%+v, %v), want SERVING", hResp, err)
	}

	// 第 3 个 Unary 必须立即报 CAPACITY_FULL。
	_, uErr := env.client.Generate(ctx, validGenerateRequest("unary-overflow"))
	if status.Code(uErr) != codes.ResourceExhausted || extractErrorInfoReason(t, uErr) != ErrorReasonCapacityFull {
		t.Fatalf("overflow unary err = %v, want ResourceExhausted/CAPACITY_FULL", uErr)
	}

	// 第 3 个 Stream 必须在首次 Recv 时报 CAPACITY_FULL（建流本身成功不代表准入成功）。
	overflowStream, sErr := env.client.GenerateStream(ctx, validGenerateRequest("stream-overflow"))
	if sErr == nil {
		_, sErr = overflowStream.Recv()
	}
	if status.Code(sErr) != codes.ResourceExhausted || extractErrorInfoReason(t, sErr) != ErrorReasonCapacityFull {
		t.Fatalf("overflow stream err = %v, want ResourceExhausted/CAPACITY_FULL", sErr)
	}

	close(unaryRelease)
	close(streamRelease)
	wg.Wait()

	if err := <-unaryErrCh; err != nil {
		t.Fatalf("in-flight unary failed: %v", err)
	}
	if err := <-streamErrCh; err != nil {
		t.Fatalf("in-flight stream failed: %v", err)
	}

	statusResp, err = env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil || statusResp.ActiveRequests != 0 {
		t.Fatalf("final GetStatus = (%+v, %v), want active=0", statusResp, err)
	}
}

func TestGenerateStreamValidationBeforeAdmission(t *testing.T) {
	// 触发条件：Worker 容量为 1 且已满载，再发送缺 user content 的非法流式请求。
	// 可观察结果：先于准入被拒，返回 InvalidArgument 而非 CAPACITY_FULL，不占用容量且不进入执行器。
	entered := make(chan struct{})
	release := make(chan struct{})
	var streamCalls atomic.Int32

	mockValidator, err := backend.NewMockExecutor(0)
	if err != nil {
		t.Fatalf("NewMockExecutor: %v", err)
	}
	exec := &controllableDualExecutor{
		validFn: mockValidator.Validate,
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
			streamCalls.Add(1)
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
			})
		},
	}

	env := startTestGRPCServer(t, 1, "worker-val-stream", exec)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		st, err := env.client.GenerateStream(ctx, validGenerateRequest("occupy"))
		if err != nil {
			done <- err
			return
		}
		for {
			_, rErr := st.Recv()
			if errors.Is(rErr, io.EOF) {
				done <- nil
				return
			}
			if rErr != nil {
				done <- rErr
				return
			}
		}
	}()
	<-entered

	invalidReq := &inferencev1.GenerateRequest{
		RequestId: "req-invalid-stream",
		Model:     "mock",
		MaxTokens: 16,
		Messages:  []*inferencev1.Message{{Role: "system", Content: proto.String("only system")}},
	}
	st, err := env.client.GenerateStream(ctx, invalidReq)
	if err == nil {
		_, err = st.Recv()
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid stream while saturated code = %v (err=%v), want InvalidArgument", status.Code(err), err)
	}
	if streamCalls.Load() != 1 {
		t.Fatalf("stream executor calls = %d, want 1", streamCalls.Load())
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("occupying stream failed: %v", err)
	}
}

func TestGenerateStreamCancellationSlotHeldUntilExecutorExits(t *testing.T) {
	// 触发条件：流式请求已发出首帧后客户端取消 RPC，但执行器暂未退出。
	// 可观察结果：执行器退出前 Worker active_requests 保持 1；执行器真正退出后归零。
	firstChunkSent := make(chan struct{})
	cancelObserved := make(chan struct{})
	allowExit := make(chan struct{})

	exec := &controllableDualExecutor{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
			if err := emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("chunk1")}},
			}); err != nil {
				return err
			}
			close(firstChunkSent)
			<-ctx.Done()
			close(cancelObserved)
			<-allowExit
			return ctx.Err()
		},
	}

	env := startTestGRPCServer(t, 1, "worker-cancel-stream", exec)
	callCtx, cancelCall := context.WithCancel(context.Background())
	stream, err := env.client.GenerateStream(callCtx, validGenerateRequest("cancel"))
	if err != nil {
		t.Fatalf("GenerateStream: %v", err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("first Recv failed: %v", err)
	}
	<-firstChunkSent

	cancelCall()
	select {
	case <-cancelObserved:
	case <-time.After(2 * time.Second):
		t.Fatal("executor did not observe stream cancellation")
	}

	// 执行器尚未返回，名额绝对不能提前归还。
	st, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
	if err != nil || st.ActiveRequests != 1 {
		t.Fatalf("GetStatus while executor still exiting = (%+v, %v), want active=1", st, err)
	}

	close(allowExit)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
		if err == nil && st.ActiveRequests == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("active_requests did not return to 0 after stream executor exited")
}

// failingSendServerStream 直接验证 grpcserver.GenerateStream 在 Send 失败时立即停止执行器并释放名额。
type failingSendServerStream struct {
	grpc.ServerStream
	ctx       context.Context
	failAfter int
	sent      int
	failErr   error
}

func (s *failingSendServerStream) Context() context.Context { return s.ctx }
func (s *failingSendServerStream) Send(*inferencev1.GenerateChunk) error {
	s.sent++
	if s.sent >= s.failAfter {
		return s.failErr
	}
	return nil
}

func TestGenerateStreamSendFailureStopsExecutorAndReleasesSlot(t *testing.T) {
	// 触发条件：第 2 次 stream.Send 返回传输错误。
	// 可观察结果：执行器立即停止后续推送并退出，GenerateStream 返回错误，Admission 名额归零。
	adm, err := worker.NewAdmission(1)
	if err != nil {
		t.Fatalf("NewAdmission: %v", err)
	}
	var emitCalls atomic.Int32
	exec := &controllableDualExecutor{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
			for i := 0; i < 5; i++ {
				emitCalls.Add(1)
				if err := emit(&inferencev1.GenerateChunk{
					Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("x")}},
				}); err != nil {
					return err
				}
			}
			return emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
			})
		},
	}

	srv, err := NewInferenceServer("worker-send-fail", adm, exec)
	if err != nil {
		t.Fatalf("NewInferenceServer: %v", err)
	}

	fakeStream := &failingSendServerStream{
		ctx:       context.Background(),
		failAfter: 2,
		failErr:   errors.New("broken pipe"),
	}
	err = srv.GenerateStream(validGenerateRequest("send-fail"), fakeStream)
	if err == nil {
		t.Fatal("expected GenerateStream error when Send fails")
	}
	if emitCalls.Load() != 2 {
		t.Fatalf("emitCalls = %d, want 2 (must stop immediately on Send failure)", emitCalls.Load())
	}
	if snap := adm.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("ActiveRequests = %d after Send failure, want 0", snap.ActiveRequests)
	}
}

func TestGenerateStreamDrainingAndForceStop(t *testing.T) {
	t.Run("排空时拒绝新流式请求", func(t *testing.T) {
		var called atomic.Int32
		exec := &controllableDualExecutor{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
				called.Add(1)
				return nil
			},
		}
		env := startTestGRPCServer(t, 2, "worker-drain-stream", exec)
		env.admission.BeginDrain()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		st, err := env.client.GenerateStream(ctx, validGenerateRequest("drain"))
		if err == nil {
			_, err = st.Recv()
		}
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("draining stream code = %v, want Unavailable", status.Code(err))
		}
		if reason := extractErrorInfoReason(t, err); reason != ErrorReasonDraining {
			t.Fatalf("draining stream ErrorInfo reason = %q, want %q", reason, ErrorReasonDraining)
		}
		if called.Load() != 0 {
			t.Fatalf("executor called %d times during drain, want 0", called.Load())
		}
	})

	t.Run("强停上下文取消在途流式执行器并归还名额", func(t *testing.T) {
		forceCtx, cancelForce := context.WithCancel(context.Background())
		defer cancelForce()

		entered := make(chan struct{})
		exec := &controllableDualExecutor{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			},
		}

		env := startTestGRPCServer(t, 1, "worker-force-stream", exec, WithForceStopContext(forceCtx))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		stream, err := env.client.GenerateStream(ctx, validGenerateRequest("force"))
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			_, rErr := stream.Recv()
			done <- rErr
		}()

		<-entered
		cancelForce()

		select {
		case rErr := <-done:
			if status.Code(rErr) != codes.Unavailable {
				t.Fatalf("force-stopped stream code = %v (err=%v), want Unavailable", status.Code(rErr), rErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("force-stopped stream did not exit promptly")
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			st, err := env.client.GetStatus(context.Background(), &inferencev1.StatusRequest{})
			if err == nil && st.ActiveRequests == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("active_requests did not return to 0 after force stop")
	})
}

func TestGenerateStreamExecutorMissingFinalReturnsInternal(t *testing.T) {
	exec := &controllableDualExecutor{
		streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
			return emit(&inferencev1.GenerateChunk{
				Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("partial")}},
			})
		},
	}
	env := startTestGRPCServer(t, 1, "worker-no-final", exec)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	st, err := env.client.GenerateStream(ctx, validGenerateRequest("no-final"))
	if err != nil {
		t.Fatalf("GenerateStream: %v", err)
	}
	if _, err := st.Recv(); err != nil {
		t.Fatalf("first Recv: %v", err)
	}
	_, err = st.Recv()
	if status.Code(err) != codes.Internal {
		t.Fatalf("missing-final stream code = %v, want Internal", status.Code(err))
	}
	statusResp, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
	if err != nil || statusResp.ActiveRequests != 0 {
		t.Fatalf("GetStatus = (%+v, %v), want active=0", statusResp, err)
	}
}

func TestGenerateStreamEmitProtocolGuardsAndSwallowedError(t *testing.T) {
	// 触发条件：执行器发送非法结构帧（nil payload/nil delta/nil final/空 finish_reason/final 后继续发帧），
	// 或在 emit 返回协议/Send 错误后故意忽略错误并返回 nil。
	// 可观察结果：Worker 端 emit 立即拒绝并阻断发送，即使执行器吞错返回 nil，GenerateStream 仍返回错误且名额归零。
	invalidChunks := []struct {
		name  string
		chunk *inferencev1.GenerateChunk
	}{
		{name: "nil payload", chunk: &inferencev1.GenerateChunk{}},
		{name: "nil delta", chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Delta{Delta: nil}}},
		{name: "nil final", chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: nil}}},
		{name: "空白 finish_reason", chunk: &inferencev1.GenerateChunk{Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "  "}}}},
	}

	for _, tc := range invalidChunks {
		t.Run(tc.name, func(t *testing.T) {
			exec := &controllableDualExecutor{
				streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
					if err := emit(tc.chunk); err != nil {
						return err
					}
					return nil
				},
			}
			env := startTestGRPCServer(t, 1, "worker-emit-guard", exec)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			st, err := env.client.GenerateStream(ctx, validGenerateRequest("guard"))
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			_, err = st.Recv()
			if status.Code(err) != codes.Internal {
				t.Fatalf("Recv code = %v (err=%v), want Internal", status.Code(err), err)
			}
			statusResp, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
			if err != nil || statusResp.ActiveRequests != 0 {
				t.Fatalf("GetStatus = (%+v, %v), want active=0", statusResp, err)
			}
		})
	}

	t.Run("final 后继续发帧且执行器吞掉 emit 错误返回 nil -> 仍报 Internal", func(t *testing.T) {
		var secondEmitErr error
		exec := &controllableDualExecutor{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
				if err := emit(&inferencev1.GenerateChunk{
					Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
				}); err != nil {
					return err
				}
				// 故意忽略 emit 返回的协议错误，模拟有缺陷的执行器吞错返回 nil。
				secondEmitErr = emit(&inferencev1.GenerateChunk{
					Payload: &inferencev1.GenerateChunk_Delta{Delta: &inferencev1.DeltaChunk{Content: proto.String("illegal-after-final")}},
				})
				return nil
			},
		}
		env := startTestGRPCServer(t, 1, "worker-swallow-proto", exec)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		st, err := env.client.GenerateStream(ctx, validGenerateRequest("swallow-proto"))
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		// 首帧 final 被发出后，后续 Recv 必须观察到 Internal 而非 io.EOF。
		if _, err := st.Recv(); err != nil {
			t.Fatalf("first Recv: %v", err)
		}
		_, err = st.Recv()
		if secondEmitErr == nil {
			t.Fatal("second emit after final should have returned error")
		}
		if status.Code(err) != codes.Internal {
			t.Fatalf("Recv after swallowed emit error code = %v (err=%v), want Internal", status.Code(err), err)
		}
		statusResp, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
		if err != nil || statusResp.ActiveRequests != 0 {
			t.Fatalf("GetStatus = (%+v, %v), want active=0", statusResp, err)
		}
	})

	t.Run("Send 在 final 失败且执行器吞错返回 nil -> GenerateStream 仍返回错误且释放名额", func(t *testing.T) {
		adm, err := worker.NewAdmission(1)
		if err != nil {
			t.Fatalf("NewAdmission: %v", err)
		}
		exec := &controllableDualExecutor{
			streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
				_ = emit(&inferencev1.GenerateChunk{
					Payload: &inferencev1.GenerateChunk_Final{Final: &inferencev1.FinalChunk{FinishReason: "stop"}},
				})
				return nil // 故意吞掉 Send 错误
			},
		}
		srv, err := NewInferenceServer("worker-swallow-send", adm, exec)
		if err != nil {
			t.Fatalf("NewInferenceServer: %v", err)
		}

		fakeStream := &failingSendServerStream{
			ctx:       context.Background(),
			failAfter: 1,
			failErr:   errors.New("broken pipe on final"),
		}
		err = srv.GenerateStream(validGenerateRequest("swallow-send"), fakeStream)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("GenerateStream err code = %v (err=%v), want Unavailable", status.Code(err), err)
		}
		if snap := adm.Snapshot(); snap.ActiveRequests != 0 {
			t.Fatalf("ActiveRequests = %d, want 0", snap.ActiveRequests)
		}
	})
}

func TestBackendSentinelErrorsMapToGRPCStatusCodes(t *testing.T) {
	// 触发条件：执行器在 Unary 与 Stream 路径分别返回 ErrModelNotFound / ErrUpstreamUnavailable / ErrUpstreamProtocol。
	// 可观察结果：精确映射为 NotFound / Unavailable / DataLoss，不泄露内部错误文案且名额归零。
	cases := []struct {
		name     string
		execErr  error
		wantCode codes.Code
	}{
		{name: "模型不存在 -> NotFound", execErr: worker.ErrModelNotFound, wantCode: codes.NotFound},
		{name: "后端不可用 -> Unavailable", execErr: worker.ErrUpstreamUnavailable, wantCode: codes.Unavailable},
		{name: "后端协议异常 -> DataLoss", execErr: worker.ErrUpstreamProtocol, wantCode: codes.DataLoss},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec := &controllableDualExecutor{
				unaryFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
					return nil, fmt.Errorf("%w: secret internal detail", tc.execErr)
				},
				streamFn: func(ctx context.Context, req *inferencev1.GenerateRequest, emit worker.StreamEmitter) error {
					return fmt.Errorf("%w: secret internal detail", tc.execErr)
				},
			}
			env := startTestGRPCServer(t, 1, "worker-err-map", exec)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			_, err := env.client.Generate(ctx, validGenerateRequest("u-err"))
			if status.Code(err) != tc.wantCode {
				t.Fatalf("Unary code = %v (err=%v), want %v", status.Code(err), err, tc.wantCode)
			}
			if strings.Contains(err.Error(), "secret internal detail") {
				t.Fatalf("Unary error leaked internal detail: %v", err)
			}

			st, err := env.client.GenerateStream(ctx, validGenerateRequest("s-err"))
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			_, err = st.Recv()
			if status.Code(err) != tc.wantCode {
				t.Fatalf("Stream code = %v (err=%v), want %v", status.Code(err), err, tc.wantCode)
			}
			if strings.Contains(err.Error(), "secret internal detail") {
				t.Fatalf("Stream error leaked internal detail: %v", err)
			}

			snap, err := env.client.GetStatus(ctx, &inferencev1.StatusRequest{})
			if err != nil || snap.ActiveRequests != 0 {
				t.Fatalf("GetStatus = (%+v, %v), want active=0", snap, err)
			}
		})
	}
}
