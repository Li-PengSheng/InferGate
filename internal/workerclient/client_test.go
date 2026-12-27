package workerclient

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inferencev1 "github.com/Li-PengSheng/InferGate/gen/inference/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type countingListener struct {
	net.Listener
	accepts atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepts.Add(1)
	}
	return conn, err
}

type stubInferenceServer struct {
	inferencev1.UnimplementedInferenceServiceServer
	getStatusCalls atomic.Int32
	generateFn     func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error)
}

func (s *stubInferenceServer) Generate(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
	if s.generateFn != nil {
		return s.generateFn(ctx, req)
	}
	content := "echo:" + req.GetRequestId()
	return &inferencev1.GenerateResponse{
		Model: req.GetModel(),
		Message: &inferencev1.Message{
			Role:    "assistant",
			Content: &content,
		},
		FinishReason: "stop",
	}, nil
}

func (s *stubInferenceServer) GetStatus(ctx context.Context, req *inferencev1.StatusRequest) (*inferencev1.StatusResponse, error) {
	s.getStatusCalls.Add(1)
	return &inferencev1.StatusResponse{WorkerId: "stub"}, nil
}

func startStubGRPCServer(t *testing.T, impl *stubInferenceServer) (string, *countingListener) {
	t.Helper()
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	ln := &countingListener{Listener: rawLn}

	srv := grpc.NewServer()
	inferencev1.RegisterInferenceServiceServer(srv, impl)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()

	t.Cleanup(func() {
		srv.Stop()
		<-done
	})

	return ln.Addr().String(), ln
}

func sampleGenerateRequest(id string) *inferencev1.GenerateRequest {
	text := "hello"
	return &inferencev1.GenerateRequest{
		RequestId: id,
		Model:     "mock",
		Messages: []*inferencev1.Message{
			{Role: "user", Content: &text},
		},
		MaxTokens: 128,
	}
}

func TestClientReusesSingleConnWithoutPerRequestProbing(t *testing.T) {
	// 触发条件：通过同一个 Client 连续及并发发起多次 Generate RPC。
	// 可观察结果：服务端 TCP Accept 次数保持为 1（复用单个 ClientConn），且不触发 GetStatus 探测。
	stub := &stubInferenceServer{}
	addr, ln := startStubGRPCServer(t, stub)

	client, err := New(addr)
	if err != nil {
		t.Fatalf("New(%q): %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })

	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.Generate(ctx, sampleGenerateRequest("seq"))
		cancel()
		if err != nil {
			t.Fatalf("sequential Generate #%d failed: %v", i, err)
		}
		if resp.GetMessage().GetContent() != "echo:seq" {
			t.Fatalf("unexpected content %q", resp.GetMessage().GetContent())
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := client.Generate(ctx, sampleGenerateRequest("conc"))
			if err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Generate failed: %v", err)
	}

	if got := ln.accepts.Load(); got != 1 {
		t.Fatalf("TCP Accept count = %d, want 1 (ClientConn must be reused)", got)
	}
	if got := stub.getStatusCalls.Load(); got != 0 {
		t.Fatalf("GetStatus calls = %d, want 0 (no per-request probing)", got)
	}
}

func TestClientSingleRequestCancelDoesNotAffectSibling(t *testing.T) {
	// 触发条件：在复用同一 ClientConn 上并发发起请求 A 与请求 B，仅取消请求 A。
	// 可观察结果：请求 A 立即返回 Canceled 且服务端感知取消，请求 B 在放行后正常成功。
	aEntered := make(chan struct{})
	bEntered := make(chan struct{})
	aServerCanceled := make(chan struct{})
	releaseB := make(chan struct{})

	stub := &stubInferenceServer{
		generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
			switch req.GetRequestId() {
			case "req-a":
				close(aEntered)
				<-ctx.Done()
				close(aServerCanceled)
				return nil, status.FromContextError(ctx.Err()).Err()
			case "req-b":
				close(bEntered)
				select {
				case <-releaseB:
					out := "b-ok"
					return &inferencev1.GenerateResponse{
						Model:        "mock",
						Message:      &inferencev1.Message{Role: "assistant", Content: &out},
						FinishReason: "stop",
					}, nil
				case <-ctx.Done():
					return nil, status.FromContextError(ctx.Err()).Err()
				}
			default:
				return nil, status.Error(codes.InvalidArgument, "unexpected id")
			}
		},
	}

	addr, ln := startStubGRPCServer(t, stub)
	client, err := New(addr)
	if err != nil {
		t.Fatalf("New(%q): %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctxA, cancelA := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelA()
	errACh := make(chan error, 1)
	go func() {
		_, err := client.Generate(ctxA, sampleGenerateRequest("req-a"))
		errACh <- err
	}()

	ctxB, cancelB := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelB()
	type bResult struct {
		resp *inferencev1.GenerateResponse
		err  error
	}
	resBCh := make(chan bResult, 1)
	go func() {
		resp, err := client.Generate(ctxB, sampleGenerateRequest("req-b"))
		resBCh <- bResult{resp: resp, err: err}
	}()

	select {
	case <-aEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("req-a did not reach server")
	}
	select {
	case <-bEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("req-b did not reach server")
	}

	cancelA()

	select {
	case errA := <-errACh:
		if status.Code(errA) != codes.Canceled {
			t.Fatalf("req-a status = %v (err=%v), want Canceled", status.Code(errA), errA)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("req-a did not return after cancel")
	}

	select {
	case <-aServerCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not observe req-a cancellation")
	}

	close(releaseB)
	select {
	case resB := <-resBCh:
		if resB.err != nil {
			t.Fatalf("req-b unexpectedly failed after sibling cancel: %v", resB.err)
		}
		if resB.resp.GetMessage().GetContent() != "b-ok" {
			t.Fatalf("req-b content = %q, want b-ok", resB.resp.GetMessage().GetContent())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("req-b did not complete")
	}

	if got := ln.accepts.Load(); got != 1 {
		t.Fatalf("TCP Accept count = %d, want 1", got)
	}
}

func TestClientStartsWhenWorkerOfflineAndFailsFastWithoutWaitForReady(t *testing.T) {
	// 触发条件：Worker 目标端口未监听（离线）。
	// 可观察结果：New 立即成功（不阻塞 Gateway 启动），Generate 快速返回 Unavailable（未启用 WaitForReady）。
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	offlineAddr := ln.Addr().String()
	_ = ln.Close()

	client, err := New(offlineAddr)
	if err != nil {
		t.Fatalf("New(%q) should succeed even when worker is offline: %v", offlineAddr, err)
	}
	t.Cleanup(func() { _ = client.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	_, err = client.Generate(ctx, sampleGenerateRequest("offline"))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected error calling offline worker, got nil")
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("status = %v (err=%v), want Unavailable", status.Code(err), err)
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("Generate took %v against offline worker; WaitForReady must not be enabled", elapsed)
	}
}

func TestClientPropagatesStructuredErrorsAndDeadline(t *testing.T) {
	t.Run("透传 ResourceExhausted 与 ErrorInfo", func(t *testing.T) {
		stub := &stubInferenceServer{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				st, err := status.New(codes.ResourceExhausted, "full").WithDetails(&errdetails.ErrorInfo{
					Reason: "CAPACITY_FULL",
					Domain: "infergate.worker",
				})
				if err != nil {
					return nil, err
				}
				return nil, st.Err()
			},
		}
		addr, _ := startStubGRPCServer(t, stub)
		client, err := New(addr)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err = client.Generate(ctx, sampleGenerateRequest("full"))
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("code = %v, want ResourceExhausted", status.Code(err))
		}
		st := status.Convert(err)
		found := false
		for _, d := range st.Details() {
			if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == "CAPACITY_FULL" {
				found = true
			}
		}
		if !found {
			t.Fatalf("ErrorInfo CAPACITY_FULL lost across gRPC round-trip: %v", st.Details())
		}
	})

	t.Run("传播 DeadlineExceeded", func(t *testing.T) {
		entered := make(chan struct{})
		exited := make(chan struct{})
		stub := &stubInferenceServer{
			generateFn: func(ctx context.Context, req *inferencev1.GenerateRequest) (*inferencev1.GenerateResponse, error) {
				close(entered)
				defer close(exited)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			},
		}
		addr, _ := startStubGRPCServer(t, stub)
		client, err := New(addr)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		_, err = client.Generate(ctx, sampleGenerateRequest("timeout"))
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("code = %v (err=%v), want DeadlineExceeded", status.Code(err), err)
		}
		select {
		case <-exited:
		case <-time.After(2 * time.Second):
			t.Fatal("server handler did not exit after deadline")
		}
	})
}

func TestClientValidationAndIdempotentClose(t *testing.T) {
	if _, err := New(""); err == nil {
		t.Fatal("New(\"\") expected error, got nil")
	}

	stub := &stubInferenceServer{}
	addr, _ := startStubGRPCServer(t, stub)
	client, err := New(addr)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("first Close() error: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close() should be idempotent, got: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.Generate(ctx, sampleGenerateRequest("after-close")); err == nil {
		t.Fatal("Generate after Close expected error, got nil")
	}
}
